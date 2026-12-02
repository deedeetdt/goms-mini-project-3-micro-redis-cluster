//! The experiments use the server's key hash and ownership lookup directly.
use micro_redis_cluster::ring::{Ring, hash};
use std::{collections::BTreeMap, env};

fn key(i: usize) -> String {
    format!("sample:{i}")
}

fn main() -> Result<(), String> {
    let args: Vec<_> = env::args().skip(1).collect();
    if args.first().map(String::as_str) == Some("classify") {
        // The final address is the node being added. All earlier ones are members.
        if args.len() < 5 {
            return Err("classify KEY_COUNT VNODES EXISTING_ADDR... NEW_ADDR".into());
        }
        let count = args[1].parse::<usize>().map_err(|e| e.to_string())?;
        let v = args[2].parse::<usize>().map_err(|e| e.to_string())?;
        let new = Ring::new(&args[3..], v)?;
        let old = Ring::new(&args[3..args.len() - 1], v)?;
        for i in 0..count {
            let key = key(i);
            let h = hash(key.as_bytes());
            println!(
                "{key},{}",
                if old.owner(h) == new.owner(h) {
                    "stable"
                } else {
                    "moving"
                }
            );
        }
        return Ok(());
    }
    if !args.is_empty() {
        return Err("usage: ring_metrics [classify ...]".into());
    }

    let nodes: Vec<_> = (0..5).map(|i| format!("127.0.0.1:{}", 7001 + i)).collect();
    let count = 100_000;
    let hashes: Vec<_> = (0..count).map(|i| hash(key(i).as_bytes())).collect();
    println!(
        "vnodes,operation,nodes_before,nodes_after,key_count,loads_before,max_over_mean,moved,modulo_moved,ideal"
    );
    for v in [1, 10, 100, 1000] {
        let before = Ring::new(&nodes[..4], v)?;
        let mut loads = BTreeMap::new();
        for addr in &nodes[..4] {
            loads.insert(addr.as_str(), 0usize);
        }
        for &h in &hashes {
            *loads.get_mut(before.owner(h).unwrap()).unwrap() += 1;
        }
        let ratio = *loads.values().max().unwrap() as f64 / (count as f64 / 4.);
        let counts = loads
            .values()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("|");
        for (action, after_n, ideal) in [("add", 5, 0.20), ("remove", 3, 0.25)] {
            let after = Ring::new(&nodes[..after_n], v)?;
            let moved = hashes
                .iter()
                .filter(|&&h| before.owner(h) != after.owner(h))
                .count();
            let modulo = hashes
                .iter()
                .filter(|&&h| h % 4 != h % after_n as u64)
                .count();
            println!(
                "{v},{action},4,{after_n},{count},{counts},{ratio:.5},{moved},{modulo},{ideal:.2}"
            );
        }
    }
    Ok(())
}
