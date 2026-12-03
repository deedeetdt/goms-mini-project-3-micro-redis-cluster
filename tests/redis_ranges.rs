use micro_redis_cluster::{
    storage::Storage,
    wire::{Frame, bulk, words},
};

#[test]
fn list_ranges_match_an_independent_inclusive_index_oracle() {
    let mut indices = vec![i64::MIN, i64::MAX];
    indices.extend(-10..=10);
    let mut cases = 0;
    for len in 0..=8 {
        let s = Storage::new(true);
        let items: Vec<String> = (0..len).map(|i| format!("item-{i}")).collect();
        for (i, item) in items.iter().enumerate() {
            assert_eq!(
                s.handle(words(&["RPUSH", "list", item])),
                Frame::Integer(i as i64 + 1)
            );
        }
        for &start in &indices {
            for &end in &indices {
                let signed = |v: i64| {
                    if v < 0 {
                        i128::from(v) + len as i128
                    } else {
                        i128::from(v)
                    }
                };
                let interval = signed(start)..=signed(end);
                let expected = items
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| interval.contains(&(*i as i128)))
                    .map(|(_, value)| bulk(value.clone()))
                    .collect();
                assert_eq!(
                    s.handle(words(&[
                        "LRANGE",
                        "list",
                        &start.to_string(),
                        &end.to_string()
                    ])),
                    Frame::Array(expected),
                    "len={len} start={start} end={end}"
                );
                cases += 1;
            }
        }
    }
    assert_eq!(cases, 4_761);
}
