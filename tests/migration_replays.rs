//! A key moves A → B → A → B while another key stays on A.
//! Each bit chooses whether a lost acknowledgment causes a control message to be replayed.
use micro_redis_cluster::{
    ring::hash,
    storage::Storage,
    wire::{Frame, bulk, err, ok, words},
};

fn invoke(s: &Storage, cmd: &[&str]) -> Frame {
    s.handle(words(cmd))
}

fn install(s: &Storage, id: &[&str; 3], bytes: &[u8]) -> Frame {
    let mut args = words(&["TAKE", id[0], id[1], id[2]]);
    args.push(bytes.to_vec());
    s.handle(args)
}

#[test]
fn three_handoffs_with_every_combination_of_control_reply_replays() {
    let stable = hash(b"stable");
    let lo = stable.to_string();
    let hi = stable.wrapping_sub(1).to_string();
    assert_ne!(stable, hash(b"queue"));
    for mask in 0..512 {
        let a = Storage::new(false);
        let b = Storage::new(false);
        assert_eq!(install(&a, &["1", "0", "0"], &[]), ok());
        let original = ["OP", "1", "100", "1", "RPUSH", "queue", "apple"];
        assert_eq!(invoke(&a, &original), Frame::Integer(1));
        let mut expected = vec![bulk("apple")];
        let mut stable_expected = Vec::new();
        let mut earlier_import: Option<(String, bytes::Bytes)> = None;
        for i in 0..3 {
            let (src, dst) = if i % 2 == 0 { (&a, &b) } else { (&b, &a) };
            let epoch = (2 + i).to_string();
            let id = [epoch.as_str(), lo.as_str(), hi.as_str()];
            let give = ["GIVE", id[0], id[1], id[2]];
            let Frame::BulkString(bytes) = invoke(src, &give) else {
                panic!("failed export")
            };
            let read = ["DO", "1", "LLEN", "queue"];
            assert_eq!(invoke(src, &read), err("REFUSED"));
            assert_eq!(invoke(dst, &read), err("REFUSED"));
            if i == 2 {
                assert_eq!(invoke(src, &["FORGET", "2", &lo, &hi]), ok());
            }
            if mask & (1 << (3 * i)) != 0 {
                assert_eq!(invoke(src, &give), Frame::BulkString(bytes.clone()));
            }
            let seq = (1 + i).to_string();
            assert_eq!(
                invoke(&a, &["OP", "1", "200", &seq, "RPUSH", "stable", &seq]),
                Frame::Integer((i + 1).into())
            );
            stable_expected.push(bulk(seq.clone()));
            assert_eq!(install(dst, &id, &bytes), ok());
            if let Some((previous_epoch, previous_snapshot)) = &earlier_import {
                let stale = [previous_epoch.as_str(), &lo, &hi];
                // The old receiver has now given up the key; the old donor owns it again.
                assert_eq!(
                    install(src, &stale, previous_snapshot),
                    err("ERR invalid ownership transition")
                );
                assert_eq!(
                    invoke(dst, &["GIVE", stale[0], &lo, &hi]),
                    err("ERR invalid ownership transition")
                );
            }
            earlier_import = Some((epoch.clone(), bytes.clone()));
            assert_eq!(
                invoke(dst, &["OP", "1", "300", &seq, "RPUSH", "queue", &seq]),
                Frame::Integer((i + 2).into())
            );
            expected.push(bulk(seq));
            if mask & (2 << (3 * i)) != 0 {
                assert_eq!(install(dst, &id, &bytes), ok());
            }
            assert_eq!(invoke(dst, &original), Frame::Integer(1));
            let forget = ["FORGET", id[0], id[1], id[2]];
            assert_eq!(invoke(src, &forget), ok());
            if mask & (4 << (3 * i)) != 0 {
                assert_eq!(invoke(src, &forget), ok());
            }
            assert_eq!(invoke(src, &original), err("REFUSED"));
            let stable_read = ["DO", "1", "LRANGE", "stable", "0", "-1"];
            assert_eq!(
                invoke(&a, &stable_read),
                Frame::Array(stable_expected.clone())
            );
            assert_eq!(invoke(&b, &stable_read), err("REFUSED"));
            assert_eq!(
                invoke(dst, &["DO", "1", "LRANGE", "queue", "0", "-1"]),
                Frame::Array(expected.clone()),
                "mask {mask}, move {i}"
            );
        }
    }
}
