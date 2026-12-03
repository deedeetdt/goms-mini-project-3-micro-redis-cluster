use super::*;
use micro_redis_cluster::wire::{err, ok};

fn key_on_donor(old: &str, staying: &str) -> String {
    let ring = Ring::new(&[old.to_owned(), staying.to_owned()], 16).unwrap();
    // This raw key hashes exactly onto the donor's first vnode.
    let key = format!("{old}#0");
    assert_eq!(ring.owner(hash(key.as_bytes())), Some(old));
    key
}

#[derive(Clone, Copy)]
enum PausePoint {
    BeforeStorageExecutes,
    AfterStorageExecutes,
}

async fn pause_with_an_outstanding_write(point: PausePoint) {
    let [c, a, b, proxy, r1, r2] = std::array::from_fn(|_| Port::reserve());
    let (coord, backend, old, staying, paused, active) = (
        c.address(),
        a.address(),
        proxy.address(),
        b.address(),
        r1.address(),
        r2.address(),
    );
    let _c = c
        .start(env!("CARGO_BIN_EXE_coordinator"), &["--vnodes", "16"])
        .await;
    let _a = a.start(env!("CARGO_BIN_EXE_storage-node"), &[]).await;
    let _b = b.start(env!("CARGO_BIN_EXE_storage-node"), &[]).await;
    let donor = Relay::start(proxy, &backend);
    ctl(&coord, &["add-node", &old]);
    ctl(&coord, &["add-node", &staying]);
    let key = key_on_donor(&old, &staying);
    let stopped = r1
        .start(env!("CARGO_BIN_EXE_router"), &["--coordinator", &coord])
        .await;
    let _active = r2
        .start(env!("CARGO_BIN_EXE_router"), &["--coordinator", &coord])
        .await;
    let mut writer = Conn::connect(&paused).await.unwrap();
    let mut peer = Conn::connect(&active).await.unwrap();

    let (mut trap, observed, peer_len, original_len, expected) = match point {
        PausePoint::BeforeStorageExecutes => {
            (donor.hold_request(b"OP"), None, 1, 2, ["peer", "paused"])
        }
        PausePoint::AfterStorageExecutes => (
            donor.drop_reply(b"OP"),
            Some(Frame::Integer(1)),
            2,
            1,
            ["paused", "peer"],
        ),
    };
    let k = key.clone();
    let pending = tokio::spawn(async move { command(&mut writer, &["RPUSH", &k, "paused"]).await });
    // In both cases the router already put the request on the wire.
    assert_eq!(trap.reached().await, observed);
    signal(&stopped, "-STOP");
    ctl(&coord, &["remove-node", &old]);
    assert_eq!(
        command(&mut peer, &["RPUSH", &key, "peer"]).await,
        Frame::Integer(peer_len)
    );
    trap.release();
    signal(&stopped, "-CONT");
    assert_eq!(pending.await.unwrap(), Frame::Integer(original_len));
    let mut resumed = Conn::connect(&paused).await.unwrap();
    for reader in [&mut peer, &mut resumed] {
        assert_eq!(
            command(reader, &["LRANGE", &key, "0", "-1"]).await,
            Frame::Array(expected.map(bulk).to_vec())
        );
        assert_eq!(command(reader, &["LLEN", &key]).await, Frame::Integer(2));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_paused_routers_pending_write_reaches_the_revoked_donor() {
    pause_with_an_outstanding_write(PausePoint::BeforeStorageExecutes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_paused_router_retries_a_write_that_already_ran_on_the_donor() {
    pause_with_an_outstanding_write(PausePoint::AfterStorageExecutes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lost_session_allocation_and_route_refresh_preserve_the_client_connection() {
    let [c, a, b, proxy, r] = std::array::from_fn(|_| Port::reserve());
    let (coord, old, staying, metadata, router) = (
        c.address(),
        a.address(),
        b.address(),
        proxy.address(),
        r.address(),
    );
    let _c = c
        .start(env!("CARGO_BIN_EXE_coordinator"), &["--vnodes", "16"])
        .await;
    let _a = a.start(env!("CARGO_BIN_EXE_storage-node"), &[]).await;
    let _b = b.start(env!("CARGO_BIN_EXE_storage-node"), &[]).await;
    ctl(&coord, &["add-node", &old]);
    ctl(&coord, &["add-node", &staying]);
    let key = key_on_donor(&old, &staying);
    let relay = Relay::start(proxy, &coord);
    let _router = r
        .start(env!("CARGO_BIN_EXE_router"), &["--coordinator", &metadata])
        .await;
    let mut client = Conn::connect(&router).await.unwrap();
    let mut allocation = relay.drop_reply(b"SESSION");
    let first_key = key.clone();
    let first = tokio::spawn(async move {
        let reply = command(&mut client, &["RPUSH", &first_key, "one"]).await;
        (reply, client)
    });
    assert!(matches!(
        allocation.reached().await,
        Some(Frame::BulkString(_))
    ));
    allocation.release();
    let (reply, mut client) = first.await.unwrap();
    assert_eq!(reply, Frame::Integer(1));

    ctl(&coord, &["remove-node", &old]);
    let mut refresh = relay.drop_reply(b"ROUTES");
    let next_key = key.clone();
    let second = tokio::spawn(async move {
        let reply = command(&mut client, &["LPUSH", &next_key, "two"]).await;
        (reply, client)
    });
    assert!(matches!(
        refresh.reached().await,
        Some(Frame::BulkString(_))
    ));
    refresh.release();
    let (reply, mut client) = second.await.unwrap();
    assert_eq!(reply, Frame::Integer(2));
    assert_eq!(
        command(&mut client, &["LRANGE", &key, "0", "-1"]).await,
        Frame::Array(vec![bulk("two"), bulk("one")])
    );
}

async fn raw(conn: &mut Conn, fields: &[&[u8]]) -> Frame {
    let args = fields.iter().map(|field| field.to_vec()).collect();
    timeout(Duration::from_secs(5), conn.call(args))
        .await
        .expect("client command timed out")
        .unwrap()
}

#[tokio::test]
async fn two_routers_preserve_binary_keys_values_and_redis_types_through_full_drain() {
    let [c, a, b, r1, r2] = std::array::from_fn(|_| Port::reserve());
    let (coord, old, staying, first, second) = (
        c.address(),
        a.address(),
        b.address(),
        r1.address(),
        r2.address(),
    );
    let _c = c
        .start(env!("CARGO_BIN_EXE_coordinator"), &["--vnodes", "4"])
        .await;
    let a = a.start(env!("CARGO_BIN_EXE_storage-node"), &[]).await;
    let _b = b.start(env!("CARGO_BIN_EXE_storage-node"), &[]).await;
    ctl(&coord, &["add-node", &old]);
    let _r1 = r1
        .start(env!("CARGO_BIN_EXE_router"), &["--coordinator", &coord])
        .await;
    let _r2 = r2
        .start(env!("CARGO_BIN_EXE_router"), &["--coordinator", &coord])
        .await;
    let mut first = Conn::connect(&first).await.unwrap();
    let mut second = Conn::connect(&second).await.unwrap();
    let key = &b"\xff\0\r\n"[..];
    let bytes = &b"\0\xff\r\n"[..];
    assert_eq!(raw(&mut first, &[b"sEt", b"", bytes]).await, ok());
    assert_eq!(
        raw(&mut second, &[b"rPush", key, bytes, b""]).await,
        Frame::Integer(2)
    );
    assert_eq!(
        raw(&mut first, &[b"LPUSH", key, b"\0", b"\r\n"]).await,
        Frame::Integer(4)
    );
    ctl(&coord, &["add-node", &staying]);
    ctl(&coord, &["remove-node", &old]);
    drop(a);
    let wrong = err("WRONGTYPE Operation against a key holding the wrong kind of value");
    for client in [&mut first, &mut second] {
        assert_eq!(raw(client, &[b"PING", bytes]).await, bulk(bytes));
        assert_eq!(command(client, &["SELECT", "0"]).await, ok());
        assert_eq!(
            command(client, &["SELECT", "1"]).await,
            err("ERR DB index is out of range")
        );
        assert_eq!(raw(client, &[b"GET", b""]).await, bulk(bytes));
        assert_eq!(
            raw(client, &[b"EXISTS", key, b"", key, b"missing"]).await,
            Frame::Integer(3)
        );
        assert_eq!(
            raw(client, &[b"LRANGE", key, b"0", b"-1"]).await,
            Frame::Array(vec![bulk("\r\n"), bulk("\0"), bulk(bytes), bulk("")])
        );
        assert_eq!(raw(client, &[b"LLEN", key]).await, Frame::Integer(4));
        assert_eq!(raw(client, &[b"GET", key]).await, wrong);
        assert_eq!(raw(client, &[b"LPUSH", b"", b"wrong type"]).await, wrong);
        for fields in [
            &["SET", "missing"][..],
            &["RPUSH", "missing"],
            &["LPUSH", "missing"],
            &["LRANGE", "missing", "0"],
            &["GET", "missing", "extra"],
            &["LLEN", "missing", "extra"],
            &["EXISTS"],
        ] {
            assert!(
                matches!(command(client, fields).await, Frame::Error(_)),
                "{fields:?}"
            );
        }
        assert_eq!(
            command(client, &["EXISTS", "missing"]).await,
            Frame::Integer(0)
        );
    }
    assert_eq!(raw(&mut first, &[b"SET", key, b"replacement"]).await, ok());
    assert_eq!(raw(&mut second, &[b"GET", key]).await, bulk("replacement"));
    assert_eq!(raw(&mut second, &[b"LLEN", key]).await, wrong);
}
