//! Clockwise-distance oracles for placement, handoff intervals and data movement.
use micro_redis_cluster::{
    ring::{Ring, hash},
    storage::Storage,
    wire::{Frame, bulk, err, ok, words},
};
use std::collections::BTreeSet;

fn clockwise_owner(ring: &Ring, position: u64) -> Option<&str> {
    ring.points
        .iter()
        .min_by_key(|(token, _)| token.wrapping_sub(position))
        .map(|(_, node)| node.as_str())
}

// Walking backwards from the included end through the queried position must
// cover less distance than walking all the way to the excluded start.
fn inside(lo: u64, hi: u64, position: u64) -> bool {
    lo == hi || hi.wrapping_sub(position) < hi.wrapping_sub(lo)
}

fn probes(tokens: &BTreeSet<u64>) -> BTreeSet<u64> {
    let mut result = BTreeSet::from([0, 1, u64::MAX / 2, u64::MAX]);
    for (&lo, &hi) in tokens.iter().rev().take(1).chain(tokens).zip(tokens) {
        result.extend([
            hi.wrapping_sub(1),
            hi,
            hi.wrapping_add(1),
            lo.wrapping_add(hi.wrapping_sub(lo) / 2),
        ]);
    }
    result
}

#[test]
fn every_pair_of_four_boundary_rings_has_one_correct_owner_per_arc() {
    let tokens = [0, 7, 1 << 63, u64::MAX];
    let rings: Vec<_> = (0..81)
        .map(|mut digits| {
            let mut ring = Ring::default();
            for token in tokens {
                match digits % 3 {
                    1 => {
                        ring.points.insert(token, "A".into());
                    }
                    2 => {
                        ring.points.insert(token, "B".into());
                    }
                    _ => {}
                }
                digits /= 3;
            }
            ring
        })
        .collect();
    let samples = probes(&BTreeSet::from(tokens));
    let mut pairs = 0;
    for old in &rings {
        for new in &rings {
            let bounds: BTreeSet<_> = old
                .points
                .keys()
                .chain(new.points.keys())
                .copied()
                .collect();
            let arcs = old.intervals(new);
            assert_eq!(arcs.len(), bounds.len());
            assert_eq!(
                arcs.iter().map(|&(_, hi)| hi).collect::<BTreeSet<_>>(),
                bounds
            );
            for &h in &samples {
                assert_eq!(old.owner(h), clockwise_owner(old, h));
                assert_eq!(new.owner(h), clockwise_owner(new, h));
                if bounds.is_empty() {
                    assert!(arcs.is_empty());
                    continue;
                }
                let mut hits = arcs.iter().filter(|&&(lo, hi)| inside(lo, hi, h));
                let &(_, end) = hits.next().expect("uncovered hash");
                assert!(
                    hits.next().is_none(),
                    "overlapping arcs for {old:?} to {new:?} at {h}"
                );
                assert_eq!(old.owner(end), clockwise_owner(old, h));
                assert_eq!(new.owner(end), clockwise_owner(new, h));
            }
            pairs += 1;
        }
    }
    assert_eq!(pairs, 6_561);
}

#[test]
fn a_single_membership_change_only_moves_keys_to_or_from_the_changed_node() {
    let addresses = ["node-a:1", "node-b:2", "node-c:3", "node-d:4"];
    let mut changes = 0;
    for vnodes in [1, 4, 32] {
        let rings: Vec<_> = (0..16)
            .map(|mask| {
                let nodes: Vec<_> = addresses
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| mask & (1 << i) != 0)
                    .map(|(_, addr)| (*addr).to_owned())
                    .collect();
                Ring::new(&nodes, vnodes).unwrap()
            })
            .collect();
        let samples = probes(&rings[15].points.keys().copied().collect());
        for old_mask in 0..16 {
            for (i, &changed) in addresses.iter().enumerate() {
                let new_mask = old_mask ^ (1 << i);
                let adding = old_mask < new_mask;
                let (old, new) = (&rings[old_mask], &rings[new_mask]);
                let mut any_moved = false;
                for &h in &samples {
                    let (before, after) = (old.owner(h), new.owner(h));
                    assert_eq!(
                        (before, after),
                        (clockwise_owner(old, h), clockwise_owner(new, h))
                    );
                    if before != after {
                        any_moved = true;
                        assert_eq!(if adding { after } else { before }, Some(changed));
                    }
                }
                assert!(any_moved, "no token moved for {changed}");
                changes += 1;
            }
        }
    }
    assert_eq!(changes, 192);
}

#[test]
fn storage_moves_exactly_the_requested_arc_including_wrap_and_equal_ends() {
    // All 32 current shard indices have a key. Three endpoints deliberately equal
    // a key hash, so dropping either side of an interval is observable in the data.
    let mut keys = Vec::new();
    let mut shards = BTreeSet::new();
    for n in 0_u32.. {
        let key = n.to_le_bytes();
        let h = hash(&key);
        if shards.insert(h % 32) {
            keys.push((key, h));
        }
        if shards.len() == 32 {
            break;
        }
    }
    let bounds = [0, u64::MAX, 1 << 63, keys[0].1, keys[1].1, keys[2].1];
    assert_eq!(BTreeSet::from(bounds).len(), 6);
    for lo in bounds {
        for hi in bounds {
            let (a, b) = (Storage::new(false), Storage::new(false));
            assert_eq!(a.handle(words(&["TAKE", "1", "0", "0", ""])), ok());
            for &(key, _) in &keys {
                let mut set = words(&["DO", "1", "SET"]);
                set.extend([key.to_vec(), key.to_vec()]);
                assert_eq!(a.handle(set), ok());
            }
            let coords = [lo.to_string(), hi.to_string()];
            let Frame::BulkString(snapshot) =
                a.handle(words(&["GIVE", "2", &coords[0], &coords[1]]))
            else {
                panic!("GIVE failed at ({lo},{hi}]");
            };
            for &(key, h) in &keys {
                let mut get = words(&["DO", "1", "GET"]);
                get.push(key.to_vec());
                let expected = if inside(lo, hi, h) {
                    err("REFUSED")
                } else {
                    bulk(key.to_vec())
                };
                assert_eq!(a.handle(get.clone()), expected, "GIVE ({lo},{hi}] at {h}");
                assert_eq!(b.handle(get), err("REFUSED"));
            }
            let mut take = words(&["TAKE", "2", &coords[0], &coords[1]]);
            take.push(snapshot.to_vec());
            assert_eq!(b.handle(take), ok());
            assert_eq!(
                a.handle(words(&["FORGET", "2", &coords[0], &coords[1]])),
                ok()
            );
            for &(key, h) in &keys {
                let mut get = words(&["DO", "1", "GET"]);
                get.push(key.to_vec());
                let (owner, other) = if inside(lo, hi, h) {
                    (&b, &a)
                } else {
                    (&a, &b)
                };
                assert_eq!(
                    owner.handle(get.clone()),
                    bulk(key.to_vec()),
                    "TAKE ({lo},{hi}] at {h}"
                );
                assert_eq!(other.handle(get), err("REFUSED"));
            }
            let moved = keys.iter().filter(|(_, h)| inside(lo, hi, *h)).count() as i64;
            assert_eq!(a.handle(words(&["COUNT"])), Frame::Integer(32 - moved));
            assert_eq!(b.handle(words(&["COUNT"])), Frame::Integer(moved));
        }
    }
}

#[test]
fn raw_key_hash_matches_independent_seed_zero_xxh3_vectors() {
    // C libxxhash 0.8.3, XXH3_64bits_withSeed(bytes, len, 0).
    // The sequence includes invalid UTF-8, NUL and the boundaries of XXH3's
    // short, midsize and long input paths.
    let input: Vec<u8> = (0..1025).map(|i| (197 * i + 255) as u8).collect();
    for (len, expected) in [
        (0, 0x2d06800538d394c2),
        (1, 0xd6bcec3c6b29d72e),
        (3, 0x498c18cbccc71865),
        (4, 0x7f35c1d709c62a11),
        (8, 0xc5784bc3bc1a62e2),
        (9, 0x2601dd4a3f067726),
        (16, 0x4c296f5f3a4cfee2),
        (17, 0xe6f004a188e40142),
        (128, 0xd72966b64032c1c0),
        (129, 0x4aa096a8abe9a6f9),
        (240, 0x7293096c0a7786e0),
        (241, 0x1451728ec60e4c67),
        (1024, 0x50265cc1183ed7c5),
        (1025, 0x0b7d486cfe00e1e7),
    ] {
        assert_eq!(hash(&input[..len]), expected, "raw key length {len}");
    }
}
