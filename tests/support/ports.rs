//! Give each process-test binary its own blocks of loopback ports. Child
//! servers must bind their advertised address after the parent's probe closes.
use std::{
    io::ErrorKind,
    net::{Ipv4Addr, SocketAddr, TcpListener, UdpSocket},
    process::{Child, Command},
    sync::{Mutex, OnceLock},
};

const FIRST: u16 = 10_000;
const BLOCK_SIZE: u16 = 256;
const BLOCKS: u16 = 64;

#[derive(Default)]
struct PortPool {
    next: u16,
    end: u16,
    // The OS releases these leases even if the test binary is killed.
    leases: Vec<UdpSocket>,
}

impl PortPool {
    fn allocate_block(&mut self) {
        let offset = (std::process::id() % u32::from(BLOCKS)) as u16;
        for i in 0..BLOCKS {
            let base = FIRST + ((offset + i) % BLOCKS) * BLOCK_SIZE;
            match UdpSocket::bind((Ipv4Addr::LOCALHOST, base)) {
                Ok(lease) => {
                    self.leases.push(lease);
                    self.next = base;
                    self.end = base + BLOCK_SIZE;
                    return;
                }
                Err(e) if e.kind() == ErrorKind::AddrInUse => continue,
                Err(e) => panic!("cannot reserve test port block at {base}: {e}"),
            }
        }
        panic!("all test port blocks are occupied");
    }

    fn listener(&mut self) -> TcpListener {
        loop {
            if self.next == self.end {
                self.allocate_block();
            }
            let port = self.next;
            self.next += 1;
            match TcpListener::bind((Ipv4Addr::LOCALHOST, port)) {
                Ok(listener) => return listener,
                Err(e) if e.kind() == ErrorKind::AddrInUse => continue,
                Err(e) => panic!("cannot bind test listener on {port}: {e}"),
            }
        }
    }
}

// On Unix, a concurrent fork can hold a copy of an open listener until exec.
// Restrict probes to this short section; child-bound addresses never keep a
// parent listener open between reservation and startup.
static LAUNCH: Mutex<()> = Mutex::new(());

pub(super) fn spawn(command: &mut Command) -> Child {
    let _launch = LAUNCH.lock().unwrap();
    command.spawn().unwrap()
}

pub(super) fn reserve() -> SocketAddr {
    // The pool is below the normal ephemeral TCP range on macOS and Linux.
    // Outgoing clients use that ephemeral range; fixtures never reuse a port
    // within this run, including the interval between a probe and child startup.
    static POOL: OnceLock<Mutex<PortPool>> = OnceLock::new();
    let _launch = LAUNCH.lock().unwrap();
    let probe = POOL.get_or_init(Mutex::default).lock().unwrap().listener();
    probe.local_addr().unwrap()
}
