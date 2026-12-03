use super::*;
use micro_redis_cluster::wire::{Args, err, ok};
use std::collections::BTreeMap;
use xxhash_rust::xxh3::xxh3_64_with_seed;

const VNODES: usize = 8;

async fn call(conn: &mut Conn, args: Args) -> Frame {
    timeout(Duration::from_secs(5), conn.call(args))
        .await
        .expect("RESP request timed out")
        .unwrap()
}

// Compute clockwise distances to the configured token names independently of
// the production Ring, coordinator table and CLI-reported counts.
async fn verify_physical_layout(
    coord: &str,
    epoch: u64,
    members: &[String],
    keys: &[Vec<u8>],
    stores: &mut [(String, Conn)],
    routers: &mut [Conn; 2],
) {
    let mut counts: BTreeMap<_, usize> = members.iter().map(|member| (member, 0)).collect();
    let mut tokens = Vec::new();
    for member in members {
        for i in 0..VNODES {
            let token = xxh3_64_with_seed(format!("{member}#{i}").as_bytes(), 0);
            tokens.push((token, member));
        }
    }
    for (i, key) in keys.iter().enumerate() {
        let position = xxh3_64_with_seed(key, 0);
        let &(_, owner) = tokens
            .iter()
            .min_by_key(|(token, member)| (token.wrapping_sub(position), *member))
            .unwrap();
        *counts.get_mut(owner).unwrap() += 1;
        let (read, expected) = if i % 2 == 0 {
            (vec![b"GET".to_vec(), key.clone()], bulk(key.clone()))
        } else {
            (
                vec![
                    b"LRANGE".to_vec(),
                    key.clone(),
                    b"0".to_vec(),
                    b"-1".to_vec(),
                ],
                Frame::Array(vec![bulk(key.clone()), bulk("tail")]),
            )
        };
        let mut probe = words(&["DO", "0"]); // an old router may still use epoch 0
        probe.extend_from_slice(&read);
        for (node, conn) in stores.iter_mut() {
            let reply = call(conn, probe.clone()).await;
            assert_eq!(
                reply,
                if node == owner {
                    expected.clone()
                } else {
                    err("REFUSED")
                },
                "epoch {epoch}, key {i}, store {node}, expected owner {owner}"
            );
        }
        for router in &mut *routers {
            assert_eq!(
                call(router, read.clone()).await,
                expected,
                "router read at epoch {epoch}, key {i}"
            );
        }
    }
    let mut expected = format!("epoch {epoch}\nprogress idle\n");
    for (node, count) in counts {
        assert!(
            count > 0,
            "vnode boundary keys should exercise every member"
        );
        expected.push_str(&format!("{node} keys {count}\n"));
    }
    assert_eq!(ctl(coord, &["status"]), expected);
}

#[tokio::test]
async fn successful_cli_changes_place_every_key_and_report_exact_counts() {
    let [c, a, b, d, e, r1, r2] = std::array::from_fn(|_| Port::reserve());
    let coord = c.address();
    let (r1addr, r2addr) = (r1.address(), r2.address());
    let _c = c
        .start(
            env!("CARGO_BIN_EXE_coordinator"),
            &["--vnodes", &VNODES.to_string()],
        )
        .await;
    let mut processes = vec![];
    let mut stores = vec![];
    let mut members = vec![];
    for port in [a, b, d, e] {
        let addr = port.address();
        processes.push(port.start(env!("CARGO_BIN_EXE_storage-node"), &[]).await);
        stores.push((addr.clone(), Conn::connect(&addr).await.unwrap()));
        members.push(addr);
    }
    for member in &members[..3] {
        ctl(&coord, &["add-node", member]);
    }
    let _r1 = r1
        .start(env!("CARGO_BIN_EXE_router"), &["--coordinator", &coord])
        .await;
    let _r2 = r2
        .start(env!("CARGO_BIN_EXE_router"), &["--coordinator", &coord])
        .await;
    let mut routers = [
        Conn::connect(&r1addr).await.unwrap(),
        Conn::connect(&r2addr).await.unwrap(),
    ];
    let mut keys = vec![vec![], vec![0xff, 0, 0x0d, 0x0a]];
    keys.extend((0..64).map(|n| format!("sample-{n}").into_bytes()));
    for member in &members {
        keys.extend((0..VNODES).map(|v| format!("{member}#{v}").into_bytes()));
    }
    for (i, key) in keys.iter().enumerate() {
        let (write, reply) = if i % 2 == 0 {
            (vec![b"SET".to_vec(), key.clone(), key.clone()], ok())
        } else {
            (
                vec![
                    b"RPUSH".to_vec(),
                    key.clone(),
                    key.clone(),
                    b"tail".to_vec(),
                ],
                Frame::Integer(2),
            )
        };
        assert_eq!(call(&mut routers[i % 2], write).await, reply);
    }
    verify_physical_layout(&coord, 3, &members[..3], &keys, &mut stores, &mut routers).await;
    ctl(&coord, &["add-node", &members[3]]);
    verify_physical_layout(&coord, 4, &members, &keys, &mut stores, &mut routers).await;
    ctl(&coord, &["remove-node", &members[0]]);
    assert_eq!(
        command(&mut stores[0].1, &["COUNT"]).await,
        Frame::Integer(0)
    );
    assert_eq!(command(&mut stores[0].1, &["READY"]).await, ok());
    drop(processes.remove(0)); // shut the drained process down before the next client read
    verify_physical_layout(
        &coord,
        5,
        &members[1..],
        &keys,
        &mut stores[1..],
        &mut routers,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fenced_set_and_multi_key_exists_resume_while_an_unrelated_key_stays_writable() {
    let [c, a, b, p, metadata, r1, r2] = std::array::from_fn(|_| Port::reserve());
    let (coord, old, backend, new, via, r1addr, r2addr) = (
        c.address(),
        a.address(),
        b.address(),
        p.address(),
        metadata.address(),
        r1.address(),
        r2.address(),
    );
    let _c = c
        .start(env!("CARGO_BIN_EXE_coordinator"), &["--vnodes", "1"])
        .await;
    let _a = a.start(env!("CARGO_BIN_EXE_storage-node"), &[]).await;
    let _b = b.start(env!("CARGO_BIN_EXE_storage-node"), &[]).await;
    let dest = Relay::start(p, &backend);
    let routes = Relay::start(metadata, &coord);
    ctl(&coord, &["add-node", &old]);
    let _r1 = r1
        .start(env!("CARGO_BIN_EXE_router"), &["--coordinator", &via])
        .await;
    let _r2 = r2
        .start(env!("CARGO_BIN_EXE_router"), &["--coordinator", &via])
        .await;
    let (stable, moving) = (format!("{old}#0"), format!("{new}#0"));
    let mut active = Conn::connect(&r1addr).await.unwrap();
    for k in [&stable, &moving] {
        assert_eq!(command(&mut active, &["SET", k, "before"]).await, ok());
    }
    let mut transfer = dest.hold_request(b"TAKE");
    let mut op = Conn::connect(&coord).await.unwrap();
    let join = tokio::spawn(async move { command(&mut op, &["add-node", &new]).await });
    assert_eq!(transfer.reached().await, None);
    let mut first = routes.hold_request(b"ROUTES");
    let mut w = Conn::connect(&r1addr).await.unwrap();
    let key = moving.clone();
    let write = tokio::spawn(async move { command(&mut w, &["SET", &key, "after"]).await });
    assert_eq!(first.reached().await, None); // the old owner refused this SET
    let mut second = routes.hold_request(b"ROUTES");
    let mut reader = Conn::connect(&r2addr).await.unwrap();
    let (s, k) = (stable.clone(), moving.clone());
    let scan =
        tokio::spawn(
            async move { command(&mut reader, &["EXISTS", &s, &k, "missing", &s, &k]).await },
        );
    assert_eq!(second.reached().await, None); // EXISTS already counted the first, stable key
    assert_eq!(
        command(&mut active, &["SET", &stable, "during"]).await,
        ok()
    );
    assert_eq!(
        command(&mut active, &["GET", &stable]).await,
        bulk("during")
    );
    assert_eq!(
        command(&mut active, &["PING"]).await,
        Frame::SimpleString("PONG".into())
    );
    first.release();
    second.release();
    assert!(!join.is_finished() && !scan.is_finished() && !write.is_finished());
    transfer.release();
    assert_eq!(join.await.unwrap(), ok());
    assert_eq!(write.await.unwrap(), ok());
    assert_eq!(scan.await.unwrap(), Frame::Integer(4));
    for router in [r1addr, r2addr] {
        let mut client = Conn::connect(&router).await.unwrap();
        assert_eq!(command(&mut client, &["GET", &moving]).await, bulk("after"));
        assert_eq!(
            command(&mut client, &["GET", &stable]).await,
            bulk("during")
        );
    }
}

async fn route_reply(gate: &mut relay::Gate) -> micro_redis_cluster::coordinator::Routes {
    let Some(Frame::BulkString(payload)) = gate.reached().await else {
        panic!("coordinator must supply a routing table");
    };
    serde_json::from_slice(&payload).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_clients_on_one_router_survive_reversed_route_replies_in_the_same_epoch() {
    let [c, a, b, p, metadata, r] = std::array::from_fn(|_| Port::reserve());
    let (coord, old, backend, new, via, router) = (
        c.address(),
        a.address(),
        b.address(),
        p.address(),
        metadata.address(),
        r.address(),
    );
    let _c = c
        .start(env!("CARGO_BIN_EXE_coordinator"), &["--vnodes", "1"])
        .await;
    let _a = a.start(env!("CARGO_BIN_EXE_storage-node"), &[]).await;
    let _b = b.start(env!("CARGO_BIN_EXE_storage-node"), &[]).await;
    let dest = Relay::start(p, &backend);
    let metadata = Relay::start(metadata, &coord);
    ctl(&coord, &["add-node", &old]);
    let _r = r
        .start(env!("CARGO_BIN_EXE_router"), &["--coordinator", &via])
        .await;
    let key = format!("{new}#0");
    let position = hash(key.as_bytes());
    let mut earlier = Conn::connect(&router).await.unwrap();
    let mut later = Conn::connect(&router).await.unwrap();
    assert_eq!(
        command(&mut earlier, &["RPUSH", &key, "seed"]).await,
        Frame::Integer(1)
    );

    let mut copying = dest.hold_request(b"TAKE");
    let mut op = Conn::connect(&coord).await.unwrap();
    let destination = new.clone();
    let add = tokio::spawn(async move { command(&mut op, &["add-node", &destination]).await });
    assert_eq!(copying.reached().await, None);
    let mut first_reply = metadata.hold_reply(b"ROUTES");
    let first_key = key.clone();
    let first =
        tokio::spawn(async move { command(&mut earlier, &["LPUSH", &first_key, "delayed"]).await });
    let before = route_reply(&mut first_reply).await;
    assert_eq!(before.ring.owner(position), Some(old.as_str()));
    copying.release();
    assert_eq!(add.await.unwrap(), ok());

    // Both sessions share one router cache. Deliver the newer response first;
    // all messages, including the original successful ROUTES reply, get through.
    let mut second_reply = metadata.hold_reply(b"ROUTES");
    let second_key = key.clone();
    let second =
        tokio::spawn(async move { command(&mut later, &["RPUSH", &second_key, "peer"]).await });
    let after = route_reply(&mut second_reply).await;
    assert_eq!(before.epoch, after.epoch);
    assert!(before.revision < after.revision);
    assert_eq!(after.ring.owner(position), Some(new.as_str()));
    second_reply.release();
    assert_eq!(second.await.unwrap(), Frame::Integer(2));
    assert!(!first.is_finished());
    first_reply.release();
    assert_eq!(first.await.unwrap(), Frame::Integer(3));
    let mut reader = Conn::connect(&router).await.unwrap();
    assert_eq!(
        command(&mut reader, &["LRANGE", &key, "0", "-1"]).await,
        Frame::Array(vec![bulk("delayed"), bulk("seed"), bulk("peer")])
    );
}
