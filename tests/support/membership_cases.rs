use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn losing_a_ready_reply_keeps_existing_data_available_and_allows_the_join() {
    let [c, a, b, proxy, r] = std::array::from_fn(|_| Port::reserve());
    let (coord, old, backend, new, router) = (
        c.address(),
        a.address(),
        b.address(),
        proxy.address(),
        r.address(),
    );
    let _c = c
        .start(env!("CARGO_BIN_EXE_coordinator"), &["--vnodes", "4"])
        .await;
    let _a = a.start(env!("CARGO_BIN_EXE_storage-node"), &[]).await;
    let _b = b.start(env!("CARGO_BIN_EXE_storage-node"), &[]).await;
    let relay = Relay::start(proxy, &backend);
    ctl(&coord, &["add-node", &old]);
    let _r = r
        .start(env!("CARGO_BIN_EXE_router"), &["--coordinator", &coord])
        .await;
    let mut client = Conn::connect(&router).await.unwrap();
    assert_eq!(
        command(&mut client, &["RPUSH", "queue", "apple"]).await,
        Frame::Integer(1)
    );
    let before = ctl(&coord, &["status"]);
    let mut gap = relay.drop_reply(b"READY");
    let mut op = Conn::connect(&coord).await.unwrap();
    let target = new.clone();
    let add = tokio::spawn(async move { command(&mut op, &["add-node", &target]).await });
    assert_eq!(gap.reached().await, Some(micro_redis_cluster::wire::ok()));
    assert_eq!(ctl(&coord, &["status"]), before);
    assert_eq!(
        command(&mut client, &["LLEN", "queue"]).await,
        Frame::Integer(1)
    );
    gap.release();
    match add.await.unwrap() {
        Frame::Error(_) => {
            // A preflight error is safe to retry only if the first attempt changed nothing.
            assert_eq!(ctl(&coord, &["status"]), before);
            ctl(&coord, &["add-node", &new]);
        }
        reply => assert_eq!(reply, micro_redis_cluster::wire::ok()),
    }
    let after = ctl(&coord, &["status"]);
    assert!(after.contains("progress idle") && after.contains(&new));
    assert_eq!(
        command(&mut client, &["LRANGE", "queue", "0", "-1"]).await,
        Frame::Array(vec![bulk("apple")])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn first_add_with_a_lost_take_reply_publishes_only_after_retry() {
    use micro_redis_cluster::wire::{err, ok};
    let [c, b, proxy, r] = std::array::from_fn(|_| Port::reserve());
    let (coord, backend, incoming, router) =
        (c.address(), b.address(), proxy.address(), r.address());
    let _c = c
        .start(env!("CARGO_BIN_EXE_coordinator"), &["--vnodes", "1"])
        .await;
    let _b = b.start(env!("CARGO_BIN_EXE_storage-node"), &[]).await;
    let relay = Relay::start(proxy, &backend);
    let _r = r
        .start(env!("CARGO_BIN_EXE_router"), &["--coordinator", &coord])
        .await;
    let mut gate = relay.drop_reply(b"TAKE");
    let mut ctl_conn = Conn::connect(&coord).await.unwrap();
    let adding =
        tokio::spawn(async move { command(&mut ctl_conn, &["add-node", &incoming]).await });
    assert_eq!(gate.reached().await, Some(ok()));
    let mut client = Conn::connect(&router).await.unwrap();
    assert_eq!(
        command(&mut client, &["GET", "k"]).await,
        err("ERR cluster has no storage nodes")
    );
    assert!(!adding.is_finished());
    gate.release();
    assert_eq!(adding.await.unwrap(), ok());
    assert_eq!(command(&mut client, &["SET", "k", "v"]).await, ok());
    assert_eq!(command(&mut client, &["GET", "k"]).await, bulk("v"));
}

#[tokio::test]
async fn rejected_membership_changes_preserve_the_epoch_members_and_data() {
    use micro_redis_cluster::wire::{err, ok, rpc};
    let [c, a, unused, dirty, r] = std::array::from_fn(|_| Port::reserve());
    let (coord, first, other, occupied, router) = (
        c.address(),
        a.address(),
        unused.address(),
        dirty.address(),
        r.address(),
    );
    let _coordinator = c
        .start(env!("CARGO_BIN_EXE_coordinator"), &["--vnodes", "4"])
        .await;
    let _first = a.start(env!("CARGO_BIN_EXE_storage-node"), &[]).await;
    let _dirty = dirty.start(env!("CARGO_BIN_EXE_storage-node"), &[]).await;
    ctl(&coord, &["add-node", &first]);
    let _router = r
        .start(env!("CARGO_BIN_EXE_router"), &["--coordinator", &coord])
        .await;
    let mut client = Conn::connect(&router).await.unwrap();
    let mut operator = Conn::connect(&coord).await.unwrap();
    assert_eq!(
        command(&mut client, &["SET", "sentinel", "intact"]).await,
        ok()
    );
    assert_eq!(
        rpc(&occupied, words(&["TAKE", "1", "0", "0", ""]))
            .await
            .unwrap(),
        ok()
    );
    assert_eq!(
        rpc(&occupied, words(&["DO", "1", "SET", "foreign", "private"]))
            .await
            .unwrap(),
        ok()
    );
    let before = ctl(&coord, &["status"]);
    for (name, addr, reason) in [
        ("add-node", &first, "already a member"),
        ("remove-node", &other, "unknown member"),
        ("remove-node", &first, "cannot remove final storage node"),
    ] {
        assert_eq!(command(&mut operator, &[name, addr]).await, err(reason));
        assert_eq!(ctl(&coord, &["status"]), before);
    }
    assert!(matches!(
        command(&mut operator, &["add-node", &occupied]).await,
        Frame::Error(_)
    ));
    assert_eq!(ctl(&coord, &["status"]), before);
    assert_eq!(
        command(&mut client, &["GET", "sentinel"]).await,
        bulk("intact")
    );
    assert_eq!(command(&mut client, &["GET", "foreign"]).await, Frame::Null);
    assert_eq!(
        rpc(&occupied, words(&["DO", "1", "GET", "foreign"]))
            .await
            .unwrap(),
        bulk("private")
    );

    let _clean = unused.start(env!("CARGO_BIN_EXE_storage-node"), &[]).await;
    assert_eq!(command(&mut operator, &["add-node", &other]).await, ok());
    assert_eq!(command(&mut operator, &["remove-node", &first]).await, ok());
    assert_eq!(
        command(&mut client, &["GET", "sentinel"]).await,
        bulk("intact")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_join_serves_a_finished_range_and_an_untouched_range_while_another_is_fenced() {
    use micro_redis_cluster::wire::{err, ok, rpc};
    let [c, a, b, proxy, metadata, r] = std::array::from_fn(|_| Port::reserve());
    let (coord, old, backend, new, routes, router) = (
        c.address(),
        a.address(),
        b.address(),
        proxy.address(),
        metadata.address(),
        r.address(),
    );
    let _coord = c
        .start(env!("CARGO_BIN_EXE_coordinator"), &["--vnodes", "4"])
        .await;
    let _a = a.start(env!("CARGO_BIN_EXE_storage-node"), &[]).await;
    let _b = b.start(env!("CARGO_BIN_EXE_storage-node"), &[]).await;
    let dest = Relay::start(proxy, &backend);
    let coordinator = Relay::start(metadata, &coord);
    ctl(&coord, &["add-node", &old]);
    let _r = r
        .start(env!("CARGO_BIN_EXE_router"), &["--coordinator", &routes])
        .await;
    // Each key hashes to a distinct receiver vnode. The coordinator visits their
    // clockwise endpoints in increasing order, including the wraparound interval.
    let mut keys: Vec<_> = (0..4).map(|i| format!("{new}#{i}")).collect();
    keys.sort_by_key(|k| hash(k.as_bytes()));
    let mut client = Conn::connect(&router).await.unwrap();
    for key in &keys {
        assert_eq!(
            command(&mut client, &["RPUSH", key, "seed"]).await,
            Frame::Integer(1)
        );
    }
    let mut first = dest.hold_request(b"TAKE");
    let mut operator = Conn::connect(&coord).await.unwrap();
    let joining = new.clone();
    let add = tokio::spawn(async move { command(&mut operator, &["add-node", &joining]).await });
    assert_eq!(first.reached().await, None);
    let mut second = dest.hold_request(b"TAKE");
    first.release();
    assert_eq!(second.reached().await, None);
    let status = ctl(&coord, &["status"]);
    assert!(status.contains("transferred 1/4 intervals"), "{status}");
    for (key, at_old, at_new) in [
        (&keys[0], err("REFUSED"), Frame::Integer(1)),
        (&keys[1], err("REFUSED"), err("REFUSED")),
        (&keys[2], Frame::Integer(1), err("REFUSED")),
    ] {
        let read = words(&["DO", "1", "LLEN", key]);
        assert_eq!(rpc(&old, read.clone()).await.unwrap(), at_old);
        assert_eq!(rpc(&new, read).await.unwrap(), at_new);
    }
    let mut waiting = Conn::connect(&router).await.unwrap();
    let middle = keys[1].clone();
    let mut retries = coordinator.hold_request(b"ROUTES");
    let in_gap =
        tokio::spawn(async move { command(&mut waiting, &["LPUSH", &middle, "middle"]).await });
    assert_eq!(retries.reached().await, None); // refusal reached the router
    retries.release();
    assert_eq!(
        command(&mut client, &["RPUSH", &keys[0], "moved"]).await,
        Frame::Integer(2)
    );
    assert_eq!(
        command(&mut client, &["RPUSH", &keys[2], "still-on-donor"]).await,
        Frame::Integer(2)
    );
    assert!(!in_gap.is_finished() && !add.is_finished());
    second.release();
    assert_eq!(add.await.unwrap(), ok());
    assert_eq!(in_gap.await.unwrap(), Frame::Integer(2));
    for (key, items) in keys.iter().zip([
        vec!["seed", "moved"],
        vec!["middle", "seed"],
        vec!["seed", "still-on-donor"],
        vec!["seed"],
    ]) {
        assert_eq!(
            command(&mut client, &["LRANGE", key, "0", "-1"]).await,
            Frame::Array(items.into_iter().map(bulk).collect())
        );
    }
}
