use super::*;
use crate::wire::{bulk, words};

fn call(s: &Storage, parts: &[&str]) -> Frame {
    s.handle(words(parts))
}
fn give(s: &Storage, epoch: u64, lo: u64, hi: u64) -> Vec<u8> {
    let Frame::BulkString(bytes) = call(
        s,
        &["GIVE", &epoch.to_string(), &lo.to_string(), &hi.to_string()],
    ) else {
        panic!("donor should own range")
    };
    bytes.to_vec()
}
fn take(s: &Storage, epoch: u64, lo: u64, hi: u64, body: Vec<u8>) -> Frame {
    let mut fields = words(&["TAKE", &epoch.to_string(), &lo.to_string(), &hi.to_string()]);
    fields.push(body);
    s.handle(fields)
}
#[test]
fn redis_commands_preserve_types_order_and_bounds() {
    let s = Storage::new(true);
    assert_eq!(call(&s, &["PING"]), Frame::SimpleString("PONG".into()));
    assert_eq!(call(&s, &["SELECT", "0"]), ok());
    assert!(matches!(call(&s, &["SELECT", "1"]), Frame::Error(_)));
    assert_eq!(call(&s, &["RPUSH", "list", "r1", "r2"]), Frame::Integer(2));
    assert_eq!(call(&s, &["LPUSH", "list", "l1", "l2"]), Frame::Integer(4));
    for (start, end, expected) in [
        ("0", "-1", vec!["l2", "l1", "r1", "r2"]),
        ("-3", "-2", vec!["l1", "r1"]),
        ("-100", "0", vec!["l2"]),
        ("3", "9223372036854775807", vec!["r2"]),
        ("2", "1", vec![]),
        ("0", "-100", vec![]),
    ] {
        assert_eq!(
            call(&s, &["LRANGE", "list", start, end]),
            Frame::Array(expected.into_iter().map(bulk).collect())
        );
    }
    assert_eq!(call(&s, &["LLEN", "none"]), Frame::Integer(0));
    assert_eq!(call(&s, &["GET", "list"]), wrong_type());
    assert_eq!(call(&s, &["SET", "list", "overwritten"]), ok());
    assert_eq!(call(&s, &["LRANGE", "list", "0", "-1"]), wrong_type());
    assert_eq!(
        call(&s, &["EXISTS", "list", "absent", "list"]),
        Frame::Integer(2)
    );
    assert!(matches!(
        call(&s, &["LRANGE", "missing", "01", "0"]),
        Frame::Error(_)
    ));
}

#[test]
fn handoff_fences_future_creations_and_preserves_raw_bytes() {
    let a = Storage::new(false);
    let b = Storage::new(false);
    assert_eq!(take(&a, 1, 0, 0, vec![]), ok());
    let mut push = words(&["DO", "1", "RPUSH"]);
    push.extend([vec![0xff, 0, 1], vec![0, 0xff], vec![]]);
    assert_eq!(a.handle(push), Frame::Integer(2));
    let range = ArcRange {
        lo: hash(b"static"),
        hi: hash(b"static") - 1,
    }; // Everything except one key's hash.
    let payload = give(&a, 2, range.lo, range.hi);
    assert_eq!(
        call(&a, &["DO", "1", "SET", "not-yet-created", "x"]),
        err("REFUSED")
    );
    assert_eq!(
        call(&b, &["DO", "2", "SET", "not-yet-created", "x"]),
        err("REFUSED")
    );
    assert_eq!(call(&a, &["DO", "1", "SET", "static", "live"]), ok());
    assert_eq!(
        take(&a, 1, range.lo, range.hi, vec![]),
        err("ERR invalid ownership transition")
    );
    assert_eq!(take(&b, 2, range.lo, range.hi, payload), ok());
    let mut read = words(&["DO", "1", "LRANGE"]);
    read.extend([vec![0xff, 0, 1], b"0".to_vec(), b"-1".to_vec()]);
    assert_eq!(
        b.handle(read),
        Frame::Array(vec![bulk(vec![0, 0xff]), bulk(vec![])])
    );
    assert_eq!(call(&b, &["DO", "1", "SET", "not-yet-created", "x"]), ok());
    assert_eq!(call(&b, &["DO", "2", "GET", "static"]), err("REFUSED"));
    assert_eq!(call(&a, &["COUNT"]), Frame::Integer(1));
}

#[test]
fn concurrent_writes_account_for_every_acknowledgement() {
    use std::sync::Barrier;
    let donor = Storage::new(false);
    let receiver = Storage::new(false);
    assert_eq!(take(&donor, 0, 0, 0, vec![]), ok());
    let clients = 12;
    let barrier = Barrier::new(clients + 1);
    std::thread::scope(|scope| {
        let mut workers = vec![];
        for i in 0..clients {
            let (d, b) = (&donor, &barrier);
            workers.push(scope.spawn(move || {
                b.wait();
                (i, call(d, &["DO", "0", "RPUSH", "list", &i.to_string()]))
            }));
        }
        barrier.wait();
        assert_eq!(take(&receiver, 1, 0, 0, give(&donor, 1, 0, 0)), ok());
        for w in workers {
            let (i, reply) = w.join().unwrap();
            if reply == err("REFUSED") {
                assert!(matches!(
                    call(&receiver, &["DO", "1", "RPUSH", "list", &i.to_string()]),
                    Frame::Integer(_)
                ));
            } else {
                assert!(matches!(reply, Frame::Integer(_)));
            }
        }
    });
    let Frame::Array(items) = call(&receiver, &["DO", "1", "LRANGE", "list", "0", "-1"]) else {
        panic!("expected list")
    };
    assert_eq!(items.len(), clients);
    for i in 0..clients {
        assert!(items.contains(&bulk(i.to_string())));
    }
    assert_eq!(call(&donor, &["COUNT"]), Frame::Integer(0));
}
#[test]
fn partial_or_invalid_take_cannot_serve_or_overwrite_keys() {
    let node = Storage::new(false);
    let h = hash(b"k");
    assert_eq!(
        take(&node, 1, h - 1, h, b"bad json".to_vec()),
        err("ERR malformed snapshot")
    );
    let outside = serde_json::to_vec(&vec![(
        b"other".to_vec(),
        Record {
            value: Value::String(vec![]),
            receipts: HashMap::new(),
        },
    )])
    .unwrap();
    assert_eq!(
        take(&node, 1, h - 1, h, outside),
        err("ERR invalid snapshot entry")
    );
    assert_eq!(call(&node, &["READY"]), ok());
    assert_eq!(take(&node, 1, h - 1, h, vec![]), ok());
    assert_eq!(call(&node, &["DO", "1", "SET", "k", "v"]), ok());
    assert_eq!(
        take(&node, 2, h - 2, h + 1, vec![]),
        err("ERR invalid ownership transition")
    );
    assert_eq!(call(&node, &["DO", "2", "GET", "k"]), bulk("v"));
}

#[test]
fn sibling_intervals_accept_one_epoch_and_reject_old_overlaps() {
    let mut leases = Ownership::new();
    for (lo, hi) in [(10, 22), (22, 60), (60, 10)] {
        let segment = ArcRange { lo, hi };
        assert!(leases.may_change(segment, 1, true));
        leases.change(segment, 1, true);
    }
    let moving = ArcRange { lo: 50, hi: 1 };
    assert!(leases.may_change(moving, 2, false));
    leases.change(moving, 2, false);
    for key in [0, 1, 2, 10, 22, 50, 51, 60, u64::MAX] {
        assert_eq!(leases.at(key).owned, (2..=50).contains(&key));
    }
    assert!(!leases.may_change(moving, 1, true));
    assert!(!leases.may_change(ArcRange { lo: 49, hi: 60 }, 3, true));
    assert!(leases.may_change(moving, 3, true));
    leases.change(moving, 3, true);
    assert!(leases.may_change(ArcRange { lo: 10, hi: 10 }, 4, false));
}

#[test]
fn lost_push_reply_is_replayed_exactly_after_handoff_and_type_change() {
    let donor = Storage::new(false);
    let receiver = Storage::new(false);
    assert_eq!(take(&donor, 1, 0, 0, vec![]), ok());
    let lost = ["OP", "1", "71", "8", "RPUSH", "list", "item"];
    assert_eq!(call(&donor, &lost), Frame::Integer(1));
    assert_eq!(
        call(&donor, &["OP", "1", "72", "5", "LPUSH", "list", "before"]),
        Frame::Integer(2)
    );
    assert_eq!(take(&receiver, 2, 0, 0, give(&donor, 2, 0, 0)), ok());
    assert_eq!(call(&donor, &lost), err("REFUSED"));
    assert_eq!(
        call(&receiver, &["OP", "2", "73", "1", "RPUSH", "list", "after"]),
        Frame::Integer(3)
    );
    assert_eq!(call(&receiver, &lost), Frame::Integer(1));
    assert_eq!(
        call(&receiver, &["DO", "2", "LRANGE", "list", "0", "-1"]),
        Frame::Array(vec![bulk("before"), bulk("item"), bulk("after")])
    );
    let set = ["OP", "2", "74", "9", "SET", "list", "hello"];
    assert_eq!(call(&receiver, &set), ok());
    assert_eq!(call(&receiver, &lost), Frame::Integer(1));
    assert_eq!(
        call(&receiver, &["OP", "2", "71", "7", "RPUSH", "list", "stale"]),
        err("ERR stale mutation sequence")
    );
    assert_eq!(call(&receiver, &["DO", "2", "GET", "list"]), bulk("hello"));
    // Replaying another session's old SET cannot overwrite a newer SET.
    assert_eq!(
        call(&receiver, &["OP", "2", "75", "12", "SET", "list", "latest"]),
        ok()
    );
    assert_eq!(call(&receiver, &set), ok());
    assert_eq!(call(&receiver, &["DO", "2", "GET", "list"]), bulk("latest"));
    // A genuine data error also consumes the sequence and survives handoff.
    let wrong = ["OP", "2", "71", "10", "RPUSH", "list", "invalid"];
    assert_eq!(call(&receiver, &wrong), wrong_type());
    assert_eq!(call(&donor, &["FORGET", "2", "0", "0"]), ok());
    assert_eq!(take(&donor, 3, 0, 0, give(&receiver, 3, 0, 0)), ok());
    assert_eq!(call(&donor, &wrong), wrong_type());
    assert_eq!(call(&donor, &lost), err("ERR stale mutation sequence"));
}

#[test]
fn transfer_retries_match_the_exact_arc_and_never_reinstall_data() {
    let a = Storage::new(false);
    let b = Storage::new(false);
    assert_eq!(take(&a, 1, 0, 0, vec![]), ok());
    let push = ["OP", "1", "27", "1", "RPUSH", "queue", "apple"];
    assert_eq!(call(&a, &push), Frame::Integer(1));
    let snapshot = give(&a, 2, 0, 0);
    assert_eq!(give(&a, 2, 0, 0), snapshot);
    assert!(matches!(call(&a, &["READY"]), Frame::Error(_)));
    assert_eq!(take(&b, 2, 0, 0, snapshot.clone()), ok());
    assert_eq!(
        call(&b, &["OP", "2", "28", "1", "RPUSH", "queue", "pear"]),
        Frame::Integer(2)
    );
    assert_eq!(take(&b, 2, 0, 0, snapshot.clone()), ok());
    assert!(matches!(take(&b, 2, 1, 2, vec![]), Frame::Error(_)));
    assert_eq!(call(&b, &push), Frame::Integer(1));
    assert_eq!(call(&a, &["FORGET", "2", "0", "0"]), ok());
    assert_eq!(call(&a, &["FORGET", "2", "0", "0"]), ok());
    assert!(matches!(
        call(&a, &["GIVE", "2", "0", "0"]),
        Frame::Error(_)
    ));

    let returning = give(&b, 3, 0, 0);
    assert!(matches!(take(&b, 2, 0, 0, snapshot), Frame::Error(_)));
    assert_eq!(take(&a, 3, 0, 0, returning), ok());
    assert_eq!(call(&b, &["FORGET", "3", "0", "0"]), ok());
    assert_eq!(
        call(&a, &["DO", "1", "LRANGE", "queue", "0", "-1"]),
        Frame::Array(vec![bulk("apple"), bulk("pear")])
    );
    assert_eq!(call(&a, &push), Frame::Integer(1));

    let latest = give(&a, 4, 0, 0);
    // A delayed cleanup from the first move must leave the new export intact.
    assert_eq!(call(&a, &["FORGET", "2", "0", "0"]), ok());
    assert_eq!(give(&a, 4, 0, 0), latest);
    assert_eq!(call(&a, &["FORGET", "4", "0", "0"]), ok());
    assert_eq!(call(&a, &["READY"]), ok());
}
