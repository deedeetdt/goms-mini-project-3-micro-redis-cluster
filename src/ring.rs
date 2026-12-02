//! A boundary belongs to its clockwise successor, including itself.
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

pub fn hash(key: &[u8]) -> u64 {
    xxhash_rust::xxh3::xxh3_64(key)
}

#[derive(Clone, Default, Serialize, Deserialize, Debug)]
pub struct Ring {
    pub points: BTreeMap<u64, String>,
}
impl Ring {
    pub fn new(nodes: &[String], vnodes: usize) -> Result<Self, String> {
        if vnodes == 0 {
            return Err("vnodes must be positive".into());
        }
        let mut points = BTreeMap::new();
        let mut seen = BTreeSet::new();
        for node in nodes {
            if !seen.insert(node) {
                return Err("duplicate storage address".into());
            }
            for i in 0..vnodes {
                let token = hash(format!("{node}#{i}").as_bytes());
                // At a collision the lexicographically smaller identity wins.
                let owner = points.entry(token).or_insert_with(|| node.clone());
                if node < owner {
                    *owner = node.clone();
                }
            }
        }
        Ok(Self { points })
    }
    pub fn owner(&self, h: u64) -> Option<&str> {
        self.points
            .range(h..)
            .next()
            .or_else(|| self.points.first_key_value())
            .map(|(_, n)| n.as_str())
    }
    pub fn intervals(&self, next: &Self) -> Vec<(u64, u64)> {
        let bounds: BTreeSet<_> = self
            .points
            .keys()
            .chain(next.points.keys())
            .copied()
            .collect();
        let Some(&mut_prev) = bounds.last() else {
            return vec![];
        };
        let mut prev = mut_prev;
        bounds
            .into_iter()
            .map(|end| {
                let lo = prev;
                prev = end;
                (lo, end)
            })
            .collect()
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn xxh3_and_boundaries() {
        assert_eq!(hash(b""), 0x2d06800538d394c2);
        let r = Ring {
            points: [(10, "a".into()), (50, "b".into())].into(),
        };
        assert_eq!(r.owner(10), Some("a"));
        assert_eq!(r.owner(11), Some("b"));
        assert_eq!(r.owner(51), Some("a"));
    }
    #[test]
    fn membership_order_is_irrelevant() {
        let a = "first".to_string();
        let b = "second".to_string();
        assert_eq!(
            Ring::new(&[a.clone(), b.clone()], 100).unwrap().points,
            Ring::new(&[b, a], 100).unwrap().points
        );
    }
}
