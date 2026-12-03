use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::{
    Mutex, RwLock,
    atomic::{AtomicUsize, Ordering},
};

use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::{
    ring::hash,
    wire::{Args, Frame, err, ok},
};

#[derive(Serialize, Deserialize)]
enum Value {
    String(Vec<u8>),
    List(VecDeque<Vec<u8>>),
}

// A router has at most one request in flight per session. Keeping the last
// receipt per session on this key therefore covers every legitimate retry.
// Receipts travel with the key so an acknowledged push can never run twice.
#[derive(Serialize, Deserialize)]
struct Record {
    value: Value,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    receipts: HashMap<u64, (u64, MutationReply)>,
}
#[derive(Copy, Clone, Serialize, Deserialize)]
enum MutationReply {
    Ok,
    Length(i64),
    WrongType,
}
impl MutationReply {
    fn frame(self) -> Frame {
        match self {
            Self::Ok => ok(),
            Self::Length(n) => Frame::Integer(n),
            Self::WrongType => wrong_type(),
        }
    }
}
#[derive(Clone, Copy)]
struct RequestId {
    session: u64,
    sequence: u64,
}

impl Record {
    fn mutate(
        &mut self,
        name: &[u8],
        mut args: std::vec::IntoIter<Vec<u8>>,
        request: Option<RequestId>,
    ) -> Frame {
        if let Some(id) = request {
            if let Some(&(last, reply)) = self.receipts.get(&id.session) {
                if id.sequence == last {
                    return reply.frame();
                }
                if id.sequence < last {
                    return err("ERR stale mutation sequence");
                }
            }
        }
        let reply = if name == b"SET" {
            // Keep receipts for previous operations even across a type change.
            self.value = Value::String(args.next().expect("SET arity already checked"));
            MutationReply::Ok
        } else if let Value::List(list) = &mut self.value {
            if name == b"LPUSH" {
                for item in args {
                    list.push_front(item);
                }
            } else {
                list.extend(args);
            }
            MutationReply::Length(list.len() as i64)
        } else {
            MutationReply::WrongType
        };
        if let Some(id) = request {
            self.receipts.insert(id.session, (id.sequence, reply));
        }
        reply.frame()
    }
}

type Snapshot = Vec<(Vec<u8>, Record)>;
type Bucket = HashMap<Vec<u8>, Record>;
type Shard = Mutex<BTreeMap<u64, Bucket>>;
const SHARDS: usize = 32;

// A ring arc (lo,hi] becomes at most two ordinary inclusive spans. Equal
// endpoints mark the whole ring, including hashes 0 and u64::MAX.
#[derive(Clone, Copy, PartialEq, Eq)]
struct ArcRange {
    lo: u64,
    hi: u64,
}
impl ArcRange {
    fn spans(self) -> Vec<(u64, u64)> {
        match self.lo.cmp(&self.hi) {
            std::cmp::Ordering::Equal => vec![(0, u64::MAX)],
            std::cmp::Ordering::Less => vec![(self.lo + 1, self.hi)],
            std::cmp::Ordering::Greater => {
                let mut spans = vec![(0, self.hi)];
                if self.lo != u64::MAX {
                    spans.push((self.lo + 1, u64::MAX));
                }
                spans
            }
        }
    }
    fn contains(self, h: u64) -> bool {
        if self.lo < self.hi {
            self.lo < h && h <= self.hi
        } else {
            h > self.lo || h <= self.hi
        }
    }
}

// The entries mark inclusive start positions. A retained revocation epoch
// prevents a delayed old TAKE from granting ownership again.
#[derive(Clone, Copy, Default)]
struct Lease {
    owned: bool,
    epoch: Option<u64>,
}
struct Ownership(BTreeMap<u64, Lease>);
impl Ownership {
    fn new() -> Self {
        Self([(0, Lease::default())].into())
    }
    fn at(&self, h: u64) -> Lease {
        *self.0.range(..=h).next_back().unwrap().1
    }
    fn may_change(&self, range: ArcRange, epoch: u64, grant: bool) -> bool {
        let valid =
            |lease: Lease| lease.owned != grant && lease.epoch.is_none_or(|old| epoch > old);
        range.spans().into_iter().all(|(start, end)| {
            valid(self.at(start)) && self.0.range(start..=end).all(|(_, lease)| valid(*lease))
        })
    }
    fn change(&mut self, range: ArcRange, epoch: u64, owned: bool) {
        for (start, end) in range.spans() {
            if let Some(next) = end.checked_add(1) {
                let previous = self.at(next);
                self.0.entry(next).or_insert(previous);
            }
            let replaced: Vec<_> = self.0.range(start..=end).map(|(&key, _)| key).collect();
            for key in replaced {
                self.0.remove(&key);
            }
            self.0.insert(
                start,
                Lease {
                    owned,
                    epoch: Some(epoch),
                },
            );
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct TransferId {
    epoch: u64,
    range: ArcRange,
}

// Transfers are issued one at a time. The active donor keeps its snapshot
// until FORGET, and the receiver remembers its most recent successful grant.
#[derive(Default)]
struct Transfers {
    export: Option<(TransferId, Bytes)>,
    last_import: Option<TransferId>,
}

pub struct Storage {
    standalone: bool,
    ownership: RwLock<Ownership>,
    // Coordinator changes are serialized. Ordinary requests never take this lock.
    transfer: Mutex<Transfers>,
    shards: [Shard; SHARDS],
    count: AtomicUsize,
}

fn number(arg: &[u8]) -> Option<u64> {
    std::str::from_utf8(arg).ok()?.parse().ok()
}
fn index(arg: &[u8]) -> Option<i64> {
    let value: i64 = std::str::from_utf8(arg).ok()?.parse().ok()?;
    (value.to_string().as_bytes() == arg).then_some(value)
}
fn arity(name: &[u8]) -> Frame {
    err(&format!(
        "ERR wrong number of arguments for '{}' command",
        String::from_utf8_lossy(name).to_ascii_lowercase()
    ))
}
fn wrong_type() -> Frame {
    err("WRONGTYPE Operation against a key holding the wrong kind of value")
}

impl Storage {
    pub fn new(standalone: bool) -> Self {
        Self {
            standalone,
            ownership: RwLock::new(Ownership::new()),
            transfer: Mutex::default(),
            shards: std::array::from_fn(|_| Shard::default()),
            count: AtomicUsize::new(0),
        }
    }
    pub fn handle(&self, mut args: Args) -> Frame {
        let Some(name) = args.first() else {
            return err("ERR empty command");
        };
        match name.to_ascii_uppercase().as_slice() {
            b"PING" => match args.len() {
                1 => Frame::SimpleString("PONG".into()),
                2 => Frame::BulkString(args.pop().unwrap().into()),
                _ => arity(name),
            },
            b"SELECT" if self.standalone => match &args[1..] {
                [db] if db.as_slice() == b"0" => ok(),
                [_] => err("ERR DB index is out of range"),
                _ => arity(name),
            },
            b"COUNT" if args.len() == 1 => {
                Frame::Integer(self.count.load(Ordering::Relaxed) as i64)
            }
            b"READY" if args.len() == 1 && !self.standalone => {
                let transfer = self.transfer.lock().unwrap();
                if transfer.export.is_none()
                    && self.count.load(Ordering::Relaxed) == 0
                    && self.ownership.read().unwrap().0.values().all(|l| !l.owned)
                {
                    ok()
                } else {
                    err("ERR node already holds data or ownership")
                }
            }
            b"DO" if args.len() >= 3 && number(&args[1]).is_some() && !self.standalone => {
                // The sender's epoch is advisory. Even after a membership change,
                // an old router may reach the correct owner for an unchanged key.
                self.execute(args.split_off(2), true, None)
            }
            b"OP" if !self.standalone && args.len() >= 6 => {
                let (Some(_epoch), Some(session), Some(sequence)) =
                    (number(&args[1]), number(&args[2]), number(&args[3]))
                else {
                    return err("ERR invalid mutation identity");
                };
                self.execute(
                    args.split_off(4),
                    true,
                    Some(RequestId { session, sequence }),
                )
            }
            b"TAKE" | b"GIVE" | b"FORGET" if !self.standalone => self.move_range(args),
            _ if self.standalone => self.execute(args, false, None),
            _ => err("ERR unsupported storage command"),
        }
    }

    fn move_range(&self, mut args: Args) -> Frame {
        let grant = args[0].eq_ignore_ascii_case(b"TAKE");
        if args.len() != if grant { 5 } else { 4 } {
            return arity(&args[0]);
        }
        let (Some(epoch), Some(lo), Some(hi)) =
            (number(&args[1]), number(&args[2]), number(&args[3]))
        else {
            return err("ERR invalid transfer coordinates");
        };
        let range = ArcRange { lo, hi };
        let id = TransferId { epoch, range };
        let mut transfer = self.transfer.lock().unwrap();
        if args[0].eq_ignore_ascii_case(b"FORGET") {
            if transfer
                .export
                .as_ref()
                .is_some_and(|(saved, _)| *saved == id)
            {
                transfer.export = None;
            }
            return ok();
        }
        if grant && transfer.last_import == Some(id) {
            return ok();
        }
        if let Some((saved, snapshot)) = &transfer.export {
            if !grant && *saved == id {
                return Frame::BulkString(snapshot.clone());
            }
        }
        if !self
            .ownership
            .read()
            .unwrap()
            .may_change(range, epoch, grant)
        {
            return err("ERR invalid ownership transition");
        }
        if transfer.export.is_some() {
            return err("ERR previous export is awaiting cleanup");
        }
        if grant {
            let payload = args.pop().unwrap();
            let items: Snapshot = if payload.is_empty() {
                vec![]
            } else {
                match serde_json::from_slice(&payload) {
                    Ok(items) => items,
                    Err(_) => return err("ERR malformed snapshot"),
                }
            };
            let mut seen = HashSet::with_capacity(items.len());
            for (key, value) in &items {
                if !range.contains(hash(key))
                    || !seen.insert(key)
                    || matches!(&value.value,Value::List(l) if l.is_empty())
                {
                    return err("ERR invalid snapshot entry");
                }
            }
            for (key, value) in items {
                let h = hash(&key);
                self.shard(h)
                    .lock()
                    .unwrap()
                    .entry(h)
                    .or_default()
                    .insert(key, value);
                self.count.fetch_add(1, Ordering::Relaxed);
            }
            // All imported values exist before the first command can be admitted.
            self.ownership.write().unwrap().change(range, epoch, true);
            transfer.last_import = Some(id);
            ok()
        } else {
            // This waits for every command admitted under the old lease to finish.
            // After revocation even an absent key cannot be created in the range.
            self.ownership.write().unwrap().change(range, epoch, false);
            let mut items: Snapshot = vec![];
            for (start, end) in range.spans() {
                for shard in &self.shards {
                    loop {
                        let mut data = shard.lock().unwrap();
                        let Some((&h, _)) = data.range(start..=end).next() else {
                            break;
                        };
                        let bucket = data.remove(&h).unwrap();
                        drop(data);
                        self.count.fetch_sub(bucket.len(), Ordering::Relaxed);
                        items.extend(bucket);
                    }
                }
            }
            // Serialization runs without any ownership or key-data lock.
            let snapshot =
                Bytes::from(serde_json::to_vec(&items).expect("snapshot consists of byte vectors"));
            transfer.export = Some((id, snapshot.clone()));
            transfer.last_import = None;
            Frame::BulkString(snapshot)
        }
    }
    fn shard(&self, h: u64) -> &Shard {
        &self.shards[(h % SHARDS as u64) as usize]
    }

    fn execute(&self, args: Args, guarded: bool, request: Option<RequestId>) -> Frame {
        let mut args = args.into_iter();
        let name = args.next().unwrap().to_ascii_uppercase();
        let mutation = matches!(name.as_slice(), b"SET" | b"LPUSH" | b"RPUSH");
        if request.is_some() && !mutation {
            return err("ERR OP requires a mutation");
        }
        let Some(key) = args.next() else {
            return arity(&name);
        };
        // All storage-side commands use one lock order: permission first, data
        // second. Holding permission across the operation closes check/use races.
        let guard = guarded.then(|| self.ownership.read().unwrap());
        let permits = |h| guard.as_ref().is_none_or(|g| g.at(h).owned);
        let h = hash(&key);
        if !permits(h) {
            return err("REFUSED");
        }
        if name == b"EXISTS" {
            let mut count = 0;
            for key in std::iter::once(key).chain(args) {
                let h = hash(&key);
                if !permits(h) {
                    return err("REFUSED");
                }
                if self
                    .shard(h)
                    .lock()
                    .unwrap()
                    .get(&h)
                    .is_some_and(|b| b.contains_key(&key))
                {
                    count += 1
                }
            }
            return Frame::Integer(count);
        }
        let mut data = self.shard(h).lock().unwrap();
        if mutation {
            if args.len() == 0 || (name == b"SET" && args.len() != 1) {
                return arity(&name);
            }
            let record = data.entry(h).or_default().entry(key).or_insert_with(|| {
                self.count.fetch_add(1, Ordering::Relaxed);
                Record {
                    value: Value::List(VecDeque::new()),
                    receipts: HashMap::new(),
                }
            });
            return record.mutate(&name, args, request);
        }
        let value = data
            .get(&h)
            .and_then(|bucket| bucket.get(&key))
            .map(|r| &r.value);
        match name.as_slice() {
            b"GET" if args.len() == 0 => match value {
                Some(Value::String(v)) => Frame::BulkString(v.clone().into()),
                Some(_) => wrong_type(),
                None => Frame::Null,
            },
            b"LLEN" if args.len() == 0 => match value {
                Some(Value::List(l)) => Frame::Integer(l.len() as i64),
                Some(_) => wrong_type(),
                None => Frame::Integer(0),
            },
            b"LRANGE" if args.len() == 2 => {
                let (Some(start), Some(stop)) =
                    (index(&args.next().unwrap()), index(&args.next().unwrap()))
                else {
                    return err("ERR value is not an integer or out of range");
                };
                match value {
                    Some(Value::List(l)) => list_range(l, start, stop),
                    Some(_) => wrong_type(),
                    None => Frame::Array(vec![]),
                }
            }
            b"GET" | b"LLEN" | b"LRANGE" => arity(&name),
            _ => err("ERR unknown command"),
        }
    }
}

fn list_range(list: &VecDeque<Vec<u8>>, start: i64, stop: i64) -> Frame {
    let len = list.len() as i64;
    let relative = |i| if i < 0 { len + i } else { i };
    let start = relative(start).max(0);
    let end = relative(stop).saturating_add(1).clamp(0, len);
    if start >= end {
        return Frame::Array(vec![]);
    }
    Frame::Array(
        list.range(start as usize..end as usize)
            .map(|v| Frame::BulkString(v.clone().into()))
            .collect(),
    )
}

#[cfg(test)]
mod tests;
