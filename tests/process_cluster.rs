//! A paused router must recover even after the drained process has exited.
#![cfg(unix)]

use micro_redis_cluster::{
    ring::{Ring, hash},
    wire::{Conn, Frame, bulk, words},
};
use std::{
    net::TcpListener,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};
use tokio::time::{sleep, timeout};

struct Process(Child);

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct Port(TcpListener);

impl Port {
    fn reserve() -> Self {
        Self(TcpListener::bind("127.0.0.1:0").unwrap())
    }

    fn address(&self) -> String {
        self.0.local_addr().unwrap().to_string()
    }

    async fn start(self, bin: &str, options: &[&str]) -> Process {
        let addr = self.address();
        drop(self);
        let mut process = Process(
            Command::new(bin)
                .args(["--listen", &addr])
                .args(options)
                .stdin(Stdio::null())
                .spawn()
                .unwrap(),
        );
        let end = Instant::now() + Duration::from_secs(5);
        loop {
            assert!(process.0.try_wait().unwrap().is_none(), "{bin} exited");
            if micro_redis_cluster::wire::rpc(&addr, words(&["PING"]))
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
        Command::new("kill")
            .args([signal, &router.0.id().to_string()])
            .status()
            .unwrap()
            .success()
    );
}

fn ctl(addr: &str, args: &[&str]) -> String {
    let mut child = Process(
        Command::new(env!("CARGO_BIN_EXE_cluster-ctl"))
            .args(["--coordinator", addr])
            .args(args)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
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
    use micro_redis_cluster::wire::{err, rpc, serve_listener};
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    use tokio::sync::{Notify, mpsc};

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

    let release = Arc::new(Notify::new());
    let gate = release.clone();
    let (began, mut waiting) = mpsc::channel(1);
    let intercepted = Arc::new(AtomicBool::new(false));
    proxy.0.set_nonblocking(true).unwrap();
    let listener = tokio::net::TcpListener::from_std(proxy.0).unwrap();
    let proxy_task = tokio::spawn(async move {
        serve_listener(listener, move |mut conn| {
            let (backend, gate, began, intercepted) = (
                backend.clone(),
                gate.clone(),
                began.clone(),
                intercepted.clone(),
            );
            async move {
                while let Some(args) = conn.receive().await? {
                    if args[0].eq_ignore_ascii_case(b"TAKE")
                        && !intercepted.swap(true, Ordering::Relaxed)
                    {
                        began.send(()).await.unwrap();
                        gate.notified().await;
                    }
                    conn.send(&rpc(&backend, args).await?).await?;
                }
                Ok(())
            }
        })
        .await
    });
    timeout(Duration::from_secs(3), async {
        while rpc(&incoming, words(&["PING"])).await.is_err() {
            assert!(
                !proxy_task.is_finished(),
                "proxy terminated during readiness"
            );
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("gate failed to listen");
    let coord_task = coord.clone();
    let joining = incoming.clone();
    let add = tokio::task::spawn_blocking(move || ctl(&coord_task, &["add-node", &joining]));
    timeout(Duration::from_secs(3), waiting.recv())
        .await
        .expect("transfer never reached the gate")
        .unwrap();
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
    release.notify_one();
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
    proxy_task.abort();
}

// The backing store applied a non-idempotent push, but retiring its proxy
// connection loses the response before the client sees it. The result must
// survive handoff along with the list and be replayed without a second push.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn applied_push_with_lost_reply_is_returned_once_after_retirement() {
    use micro_redis_cluster::wire::{rpc, serve_listener};
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    use tokio::sync::{Notify, mpsc};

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
    let (applied, mut applied_rx) = mpsc::channel(1);
    let discard = Arc::new(Notify::new());
    let gate = discard.clone();
    let once = Arc::new(AtomicBool::new(false));
    proxy.0.set_nonblocking(true).unwrap();
    let listener = tokio::net::TcpListener::from_std(proxy.0).unwrap();
    let proxy_task = tokio::spawn(async move {
        serve_listener(listener, move |mut conn| {
            let (backend, gate, applied, once) =
                (backend.clone(), gate.clone(), applied.clone(), once.clone());
            async move {
                while let Some(args) = conn.receive().await? {
                    let interrupt = args.iter().any(|part| part == b"delayed-item")
                        && !once.swap(true, Ordering::Relaxed);
                    let reply = rpc(&backend, args).await?;
                    if interrupt {
                        applied.send(reply).await.unwrap();
                        gate.notified().await;
                        return Ok(());
                    }
                    conn.send(&reply).await?;
                }
                Ok(())
            }
        })
        .await
    });
    timeout(Duration::from_secs(3), async {
        while rpc(&retiring, words(&["PING"])).await.is_err() {
            assert!(
                !proxy_task.is_finished(),
                "proxy terminated during readiness"
            );
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("donor proxy failed readiness");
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
    let key1 = key.clone();
    let first =
        tokio::spawn(async move { command(&mut writer, &["RPUSH", &key1, "delayed-item"]).await });
    assert_eq!(
        timeout(Duration::from_secs(3), applied_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        Frame::Integer(1)
    );
    ctl(&coord, &["remove-node", &retiring]);
    assert_eq!(
        command(&mut concurrent, &["RPUSH", &key, "later-item"]).await,
        Frame::Integer(2)
    );
    discard.notify_one();
    assert_eq!(first.await.unwrap(), Frame::Integer(1));
    let mut first_router = Conn::connect(&r1_addr).await.unwrap();
    for reader in [&mut first_router, &mut concurrent] {
        assert_eq!(
            command(reader, &["LRANGE", &key, "0", "-1"]).await,
            Frame::Array(vec![bulk("delayed-item"), bulk("later-item")])
        );
    }
    proxy_task.abort();
}
