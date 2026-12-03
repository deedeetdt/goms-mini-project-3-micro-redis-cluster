//! A paused router must recover even after the drained process has exited.
#![cfg(unix)]

use micro_redis_cluster::{
    ring::{Ring, hash},
    wire::{Conn, Frame, bulk, words},
};
use std::{
    net::SocketAddr,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};
use tokio::time::{sleep, timeout};

#[path = "support/ports.rs"]
mod ports;
#[path = "support/relay.rs"]
mod relay;
use relay::Relay;

struct Process(Child);

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct Port(SocketAddr);

impl Port {
    fn reserve() -> Self {
        Self(ports::reserve())
    }

    fn address(&self) -> String {
        self.0.to_string()
    }

    async fn start(self, bin: &str, options: &[&str]) -> Process {
        let addr = self.address();
        Process::start(&addr, bin, options).await
    }
}

impl Process {
    async fn start(addr: &str, bin: &str, options: &[&str]) -> Process {
        let mut process = Process(ports::spawn(
            Command::new(bin)
                .args(["--listen", addr])
                .args(options)
                .stdin(Stdio::null()),
        ));
        let end = Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(status) = process.0.try_wait().unwrap() {
                panic!("{bin} exited with {status} during startup at {addr}");
            }
            if micro_redis_cluster::wire::rpc(addr, words(&["PING"]))
                .await
                .is_ok()
            {
                return process;
            }
            assert!(Instant::now() < end, "{bin} failed readiness");
            sleep(Duration::from_millis(10)).await;
        }
    }
}

fn signal(router: &Process, signal: &str) {
    assert!(
        ports::spawn(Command::new("kill").args([signal, &router.0.id().to_string()]))
            .wait()
            .unwrap()
            .success()
    );
}

fn ctl(addr: &str, args: &[&str]) -> String {
    let mut child = Process(ports::spawn(
        Command::new(env!("CARGO_BIN_EXE_cluster-ctl"))
            .args(["--coordinator", addr])
            .args(args)
            .stdout(Stdio::piped()),
    ));
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(status) = child.0.try_wait().unwrap() {
            assert!(status.success(), "ctl {args:?}: {status}");
            let mut output = String::new();
            std::io::Read::read_to_string(&mut child.0.stdout.take().unwrap(), &mut output)
                .unwrap();
            return output;
        }
        assert!(Instant::now() < deadline, "ctl hung: {args:?}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

async fn command(conn: &mut Conn, args: &[&str]) -> Frame {
    timeout(Duration::from_secs(5), conn.call(words(args)))
        .await
        .expect("a valid client operation timed out")
        .unwrap()
}

#[tokio::test]
async fn paused_router_recovers_after_donor_shutdown() {
    let [c, a, b, r1, r2] = std::array::from_fn(|_| Port::reserve());
    let (coord, first, second, r1_addr, r2_addr) = (
        c.address(),
        a.address(),
        b.address(),
        r1.address(),
        r2.address(),
    );
    let _coordinator = c
        .start(env!("CARGO_BIN_EXE_coordinator"), &["--vnodes", "16"])
        .await;
    let donor = a.start(env!("CARGO_BIN_EXE_storage-node"), &[]).await;
    let _receiver = b.start(env!("CARGO_BIN_EXE_storage-node"), &[]).await;
    ctl(&coord, &["add-node", &first]);
    ctl(&coord, &["add-node", &second]);

    // Select a key known to belong to the retiring node. Exercise duplicate EXISTS
    // arguments across two owners and keep the stale client's TCP session open.
    let ring = Ring::new(&[first.clone(), second.clone()], 16).unwrap();
    let key_at = |node: &str| {
        (0..100_000)
            .map(|i| format!("key-{i}"))
            .find(|k| ring.owner(hash(k.as_bytes())) == Some(node))
            .unwrap()
    };
    let (moving, stable) = (key_at(&first), key_at(&second));
    let _router1 = r1
        .start(env!("CARGO_BIN_EXE_router"), &["--coordinator", &coord])
        .await;
    let router2 = r2
        .start(env!("CARGO_BIN_EXE_router"), &["--coordinator", &coord])
        .await;
    let mut current = Conn::connect(&r1_addr).await.unwrap();
    let mut stale = Conn::connect(&r2_addr).await.unwrap();
    assert_eq!(
        command(&mut stale, &["RPUSH", &moving, "first"]).await,
        Frame::Integer(1)
    );
    assert_eq!(
        command(&mut stale, &["LPUSH", &stable, "unchanged"]).await,
        Frame::Integer(1)
    );
    assert_eq!(
        command(&mut current, &["EXISTS", &moving, &stable, &moving]).await,
        Frame::Integer(3)
    );
    signal(&router2, "-STOP");
    ctl(&coord, &["remove-node", &first]);
    drop(donor);
    assert_eq!(
        command(&mut current, &["RPUSH", &moving, "second"]).await,
        Frame::Integer(2)
    );
    signal(&router2, "-CONT");
    assert_eq!(
        command(&mut stale, &["RPUSH", &moving, "third"]).await,
        Frame::Integer(3)
    );
    for conn in [&mut current, &mut stale] {
        assert_eq!(
            command(conn, &["LRANGE", &moving, "0", "-1"]).await,
            Frame::Array(vec![bulk("first"), bulk("second"), bulk("third")])
        );
        assert_eq!(command(conn, &["LLEN", &stable]).await, Frame::Integer(1));
    }
    let status = ctl(&coord, &["status"]);
    assert!(
        status.contains(&second) && !status.contains(&first),
        "{status}"
    );
}

// Hold the destination's first TAKE behind an explicit barrier. The coordinator
// cannot finish the handoff until this test releases it. Other keys still need
// to accept writes while the donor is fenced and the destination cannot serve.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unchanged_keys_progress_while_range_copy_is_held() {
    use micro_redis_cluster::wire::{err, rpc};

    let [c, donor, receiver, proxy, r] = std::array::from_fn(|_| Port::reserve());
    let (coord, old, backend, incoming, router) = (
        c.address(),
        donor.address(),
        receiver.address(),
        proxy.address(),
        r.address(),
    );
    let _coordinator = c
        .start(env!("CARGO_BIN_EXE_coordinator"), &["--vnodes", "1"])
        .await;
    let _source = donor.start(env!("CARGO_BIN_EXE_storage-node"), &[]).await;
    let _dest = receiver
        .start(env!("CARGO_BIN_EXE_storage-node"), &[])
        .await;
    ctl(&coord, &["add-node", &old]);
    let _router = r
        .start(env!("CARGO_BIN_EXE_router"), &["--coordinator", &coord])
        .await;

    let next = Ring::new(&[old.clone(), incoming.clone()], 1).unwrap();
    let stable = (0..)
        .map(|i| format!("stable-{i}"))
        .find(|k| next.owner(hash(k.as_bytes())) == Some(old.as_str()))
        .unwrap();
    let moving = (0..)
        .map(|i| format!("new-{i}"))
        .find(|k| next.owner(hash(k.as_bytes())) == Some(incoming.as_str()))
        .unwrap();

    let relay = Relay::start(proxy, &backend);
    let mut transfer = relay.hold_request(b"TAKE");
    let coord_task = coord.clone();
    let joining = incoming.clone();
    let add = tokio::task::spawn_blocking(move || ctl(&coord_task, &["add-node", &joining]));
    assert_eq!(transfer.reached().await, None);
    let status = ctl(&coord, &["status"]);
    assert!(status.contains("progress transferring 0/1"), "{status}");
    assert!(
        status.contains(&old) && status.contains(&incoming),
        "{status}"
    );
    let mut operator = Conn::connect(&coord).await.unwrap();
    assert_eq!(
        command(&mut operator, &["remove-node", &old]).await,
        err("membership change busy")
    );
    assert_eq!(
        rpc(&old, words(&["DO", "1", "RPUSH", &moving, "rejected"]))
            .await
            .unwrap(),
        err("REFUSED")
    );
    let mut client = Conn::connect(&router).await.unwrap();
    assert_eq!(
        command(&mut client, &["RPUSH", &stable, "during-copy"]).await,
        Frame::Integer(1)
    );
    // The rejected write addressed an absent key. It must not appear at cutover.
    transfer.release();
    add.await.unwrap();
    assert_eq!(
        command(&mut client, &["LLEN", &moving]).await,
        Frame::Integer(0)
    );
    assert_eq!(
        command(&mut client, &["RPUSH", &moving, "after-copy"]).await,
        Frame::Integer(1)
    );
    assert_eq!(
        command(&mut client, &["LRANGE", &stable, "0", "-1"]).await,
        Frame::Array(vec![bulk("during-copy")])
    );
}

// The backing store applied a non-idempotent push, but retiring its proxy
// connection loses the response before the client sees it. The result must
// survive handoff along with the list and be replayed without a second push.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn applied_push_with_lost_reply_is_returned_once_after_retirement() {
    let [c, donor, proxy, receiver, r1, r2] = std::array::from_fn(|_| Port::reserve());
    let (coord, backend, retiring, staying, r1_addr, r2_addr) = (
        c.address(),
        donor.address(),
        proxy.address(),
        receiver.address(),
        r1.address(),
        r2.address(),
    );
    let _coordinator = c
        .start(env!("CARGO_BIN_EXE_coordinator"), &["--vnodes", "16"])
        .await;
    let _donor = donor.start(env!("CARGO_BIN_EXE_storage-node"), &[]).await;
    let _receiver = receiver
        .start(env!("CARGO_BIN_EXE_storage-node"), &[])
        .await;
    let relay = Relay::start(proxy, &backend);
    ctl(&coord, &["add-node", &retiring]);
    ctl(&coord, &["add-node", &staying]);
    let ring = Ring::new(&[retiring.clone(), staying], 16).unwrap();
    let key = (0..)
        .map(|i| format!("interrupted-{i}"))
        .find(|k| ring.owner(hash(k.as_bytes())) == Some(retiring.as_str()))
        .unwrap();
    let _r1 = r1
        .start(env!("CARGO_BIN_EXE_router"), &["--coordinator", &coord])
        .await;
    let _r2 = r2
        .start(env!("CARGO_BIN_EXE_router"), &["--coordinator", &coord])
        .await;
    let mut writer = Conn::connect(&r1_addr).await.unwrap();
    let mut concurrent = Conn::connect(&r2_addr).await.unwrap();
    let mut lost = relay.drop_reply(b"OP");
    let key1 = key.clone();
    let first =
        tokio::spawn(async move { command(&mut writer, &["RPUSH", &key1, "delayed-item"]).await });
    assert_eq!(lost.reached().await, Some(Frame::Integer(1)));
    ctl(&coord, &["remove-node", &retiring]);
    assert_eq!(
        command(&mut concurrent, &["RPUSH", &key, "later-item"]).await,
        Frame::Integer(2)
    );
    lost.release();
    assert_eq!(first.await.unwrap(), Frame::Integer(1));
    let mut first_router = Conn::connect(&r1_addr).await.unwrap();
    for reader in [&mut first_router, &mut concurrent] {
        assert_eq!(
            command(reader, &["LRANGE", &key, "0", "-1"]).await,
            Frame::Array(vec![bulk("delayed-item"), bulk("later-item")])
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retries_connect_when_a_removed_address_returns_during_refresh() {
    let [c, a, b, proxy, r] = std::array::from_fn(|_| Port::reserve());
    let (coord, old, other, metadata, router) = (
        c.address(),
        a.address(),
        b.address(),
        proxy.address(),
        r.address(),
    );
    let _coordinator = c
        .start(env!("CARGO_BIN_EXE_coordinator"), &["--vnodes", "1"])
        .await;
    let original = a.start(env!("CARGO_BIN_EXE_storage-node"), &[]).await;
    let _other = b.start(env!("CARGO_BIN_EXE_storage-node"), &[]).await;
    ctl(&coord, &["add-node", &old]);
    ctl(&coord, &["add-node", &other]);
    let ring = Ring::new(&[old.clone(), other], 1).unwrap();
    let key = (0..)
        .map(|i| format!("reused-{i}"))
        .find(|k| ring.owner(hash(k.as_bytes())) == Some(old.as_str()))
        .unwrap();

    let relay = Relay::start(proxy, &coord);
    let _router = r
        .start(env!("CARGO_BIN_EXE_router"), &["--coordinator", &metadata])
        .await;
    let mut seed = Conn::connect(&router).await.unwrap();
    assert_eq!(
        command(&mut seed, &["RPUSH", &key, "first"]).await,
        Frame::Integer(1)
    );
    ctl(&coord, &["remove-node", &old]);
    drop(original);

    // A fresh client on the same router has the stale route and no pooled socket.
    let mut refresh = relay.hold_request(b"ROUTES");
    let mut client = Conn::connect(&router).await.unwrap();
    let moving = key.clone();
    let write =
        tokio::spawn(async move { command(&mut client, &["RPUSH", &moving, "second"]).await });
    assert_eq!(refresh.reached().await, None);
    let _replacement = Process::start(&old, env!("CARGO_BIN_EXE_storage-node"), &[]).await;
    ctl(&coord, &["add-node", &old]);
    refresh.release();

    assert_eq!(write.await.unwrap(), Frame::Integer(2));
    assert_eq!(
        command(&mut seed, &["LRANGE", &key, "0", "-1"]).await,
        Frame::Array(vec![bulk("first"), bulk("second")])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lost_handoff_replies_preserve_accepted_writes_and_finish_removal() {
    use micro_redis_cluster::wire::{err, ok, rpc};
    let [c, a, b, proxy_a, proxy_b, stale, current] = std::array::from_fn(|_| Port::reserve());
    let (coord, backend_a, backend_b, donor, receiver, r0, r1) = (
        c.address(),
        a.address(),
        b.address(),
        proxy_a.address(),
        proxy_b.address(),
        stale.address(),
        current.address(),
    );
    let _coordinator = c
        .start(env!("CARGO_BIN_EXE_coordinator"), &["--vnodes", "1"])
        .await;
    let _a = a.start(env!("CARGO_BIN_EXE_storage-node"), &[]).await;
    let _b = b.start(env!("CARGO_BIN_EXE_storage-node"), &[]).await;
    let source = Relay::start(proxy_a, &backend_a);
    let dest = Relay::start(proxy_b, &backend_b);

    // This router remembers B from before A joined. It can reach B as soon
    // as B owns the key again, even while the returning TAKE reply is held.
    ctl(&coord, &["add-node", &receiver]);
    let _r0 = stale
        .start(env!("CARGO_BIN_EXE_router"), &["--coordinator", &coord])
        .await;
    ctl(&coord, &["add-node", &donor]);
    let _r1 = current
        .start(env!("CARGO_BIN_EXE_router"), &["--coordinator", &coord])
        .await;
    let ring = Ring::new(&[donor.clone(), receiver.clone()], 1).unwrap();
    let key = (0..)
        .map(|i| format!("handoff-{i}"))
        .find(|k| ring.owner(hash(k.as_bytes())) == Some(donor.as_str()))
        .unwrap();
    let mut client = Conn::connect(&r1).await.unwrap();
    assert_eq!(
        command(&mut client, &["RPUSH", &key, "first"]).await,
        Frame::Integer(1)
    );

    let mut give = source.drop_reply(b"GIVE");
    let mut take = dest.drop_reply(b"TAKE");
    let mut operator = Conn::connect(&coord).await.unwrap();
    let leaving = donor.clone();
    let mut removal =
        tokio::spawn(async move { command(&mut operator, &["remove-node", &leaving]).await });
    assert!(matches!(give.reached().await, Some(Frame::BulkString(_))));
    assert_eq!(
        rpc(&donor, words(&["DO", "1", "LLEN", &key]))
            .await
            .unwrap(),
        err("REFUSED")
    );
    assert_eq!(
        rpc(&receiver, words(&["DO", "1", "LLEN", &key]))
            .await
            .unwrap(),
        err("REFUSED")
    );
    give.release();

    tokio::select! {
        observed = take.reached() => assert_eq!(observed, Some(ok())),
        early = &mut removal => panic!("remove returned before TAKE: {early:?}"),
    }
    let mut stale_client = Conn::connect(&r0).await.unwrap();
    assert_eq!(
        command(&mut stale_client, &["RPUSH", &key, "second"]).await,
        Frame::Integer(2)
    );

    let mut cleanup = source.drop_reply(b"FORGET");
    take.release();
    tokio::select! {
        observed = cleanup.reached() => assert_eq!(observed, Some(ok())),
        early = &mut removal => panic!("remove returned before donor cleanup: {early:?}"),
    }
    // The route has been published, but remove cannot report successful drain
    // until it knows that the donor released its saved export.
    assert_eq!(
        command(&mut client, &["LLEN", &key]).await,
        Frame::Integer(2)
    );
    assert!(!removal.is_finished());
    cleanup.release();
    assert_eq!(removal.await.unwrap(), ok());
    assert_eq!(rpc(&donor, words(&["READY"])).await.unwrap(), ok());
    assert_eq!(
        command(&mut client, &["LRANGE", &key, "0", "-1"]).await,
        Frame::Array(vec![bulk("first"), bulk("second")])
    );
    ctl(&coord, &["add-node", &donor]);
    assert_eq!(
        command(&mut stale_client, &["LRANGE", &key, "0", "-1"]).await,
        Frame::Array(vec![bulk("first"), bulk("second")])
    );
}

#[path = "support/concurrent_list.rs"]
mod concurrent_list;
#[path = "support/membership_cases.rs"]
mod membership_cases;
#[path = "support/router_cases.rs"]
mod router_cases;

#[path = "support/course_cases.rs"]
mod course_cases;
