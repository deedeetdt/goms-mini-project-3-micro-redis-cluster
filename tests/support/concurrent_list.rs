use super::*;
use std::{collections::VecDeque, sync::Arc};
use tokio::sync::Barrier;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_mixed_push_receipt_matches_the_list_order_across_a_drain() {
    const CLIENTS: usize = 8;
    const WRITES: usize = 16;
    let [c, a, b, destination, metadata, r1, r2] = std::array::from_fn(|_| Port::reserve());
    let (coord, old, backend, new, routes, routers) = (
        c.address(),
        a.address(),
        b.address(),
        destination.address(),
        metadata.address(),
        [r1.address(), r2.address()],
    );
    let _coord = c
        .start(env!("CARGO_BIN_EXE_coordinator"), &["--vnodes", "1"])
        .await;
    let _old = a.start(env!("CARGO_BIN_EXE_storage-node"), &[]).await;
    let _new = b.start(env!("CARGO_BIN_EXE_storage-node"), &[]).await;
    let dest = Relay::start(destination, &backend);
    let coordinator = Relay::start(metadata, &coord);
    ctl(&coord, &["add-node", &old]);
    ctl(&coord, &["add-node", &new]);
    let _r1 = r1
        .start(env!("CARGO_BIN_EXE_router"), &["--coordinator", &routes])
        .await;
    let _r2 = r2
        .start(env!("CARGO_BIN_EXE_router"), &["--coordinator", &routes])
        .await;

    let key = format!("{old}#0");
    let ready = Arc::new(Barrier::new(CLIENTS + 1));
    let resume = Arc::new(Barrier::new(CLIENTS + 1));
    let mut writers = vec![];
    for client in 0..CLIENTS {
        let (ready, resume, key) = (ready.clone(), resume.clone(), key.clone());
        let mut conn = Conn::connect(&routers[client % 2]).await.unwrap();
        writers.push(tokio::spawn(async move {
            let mut receipts = vec![];
            let mut previous = 0;
            for sequence in 0..WRITES {
                if sequence == 1 {
                    ready.wait().await;
                    resume.wait().await;
                }
                let left = (client + sequence) % 2 == 0;
                let item = format!("{client}/{sequence}");
                let cmd = if left { "LPUSH" } else { "RPUSH" };
                let reply = command(&mut conn, &[cmd, &key, &item]).await;
                let Frame::Integer(length) = reply else {
                    panic!("unexpected push reply for {item}: {reply:?}");
                };
                assert!(length > previous, "length regressed for {item}");
                previous = length;
                receipts.push((length, left, item));
            }
            receipts
        }));
    }
    timeout(Duration::from_secs(5), ready.wait())
        .await
        .expect("writers did not finish the first round");
    let mut transfer = dest.hold_request(b"TAKE");
    let mut operator = Conn::connect(&coord).await.unwrap();
    let removal = tokio::spawn(async move { command(&mut operator, &["remove-node", &old]).await });
    assert_eq!(transfer.reached().await, None);
    let mut retry = coordinator.hold_request(b"ROUTES");
    resume.wait().await;
    assert_eq!(retry.reached().await, None); // a writer reached the ownership gap
    retry.release();
    transfer.release();
    assert_eq!(removal.await.unwrap(), micro_redis_cluster::wire::ok());

    let mut receipts = vec![];
    for task in writers {
        receipts.extend(task.await.unwrap());
    }
    receipts.sort_by_key(|(length, _, _)| *length);
    assert_eq!(receipts.len(), CLIENTS * WRITES);
    // With only single-item pushes, the returned length identifies the exact serial
    // position. Replaying in that order determines the entire final list.
    let mut expected = VecDeque::new();
    for (i, (length, left, item)) in receipts.into_iter().enumerate() {
        assert_eq!(
            length,
            (i + 1) as i64,
            "missing or duplicate push receipt for {item}"
        );
        if left {
            expected.push_front(bulk(item));
        } else {
            expected.push_back(bulk(item));
        }
    }
    let expected = Frame::Array(expected.into());
    for router in routers {
        let mut reader = Conn::connect(&router).await.unwrap();
        assert_eq!(
            command(&mut reader, &["LRANGE", &key, "0", "-1"]).await,
            expected
        );
    }
}
