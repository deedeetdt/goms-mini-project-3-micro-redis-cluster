//! Enumerate all serial orders of handoff messages and ambiguous client deliveries
//! in a small model. Every step calls the same storage handler as the TCP server.
use micro_redis_cluster::{
    storage::Storage,
    wire::{Args, Frame, bulk, err, ok, words},
};
use std::collections::HashSet;

const KEY: &str = "queue";
const ITEMS: [[&str; 2]; 2] = [["a1", "a2"], ["b1", "b2"]];

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
enum Step {
    Give,
    Take,
    Forget,
    Deliver { client: usize, attempt: usize },
}

fn schedules() -> Vec<Vec<Step>> {
    use Step::*;
    let coordinator = [Give, Take, Forget];
    let deliveries = |client| [0, 1].map(|attempt| Deliver { client, attempt });

    fn merge(lanes: [&[Step]; 3], prefix: &mut Vec<Step>, all: &mut Vec<Vec<Step>>) {
        if lanes.iter().all(|lane| lane.is_empty()) {
            all.push(prefix.clone());
            return;
        }
        for (i, lane) in lanes.iter().enumerate() {
            if let Some((head, tail)) = lane.split_first() {
                let mut rest = lanes;
                rest[i] = tail;
                prefix.push(*head);
                merge(rest, prefix, all);
                prefix.pop();
            }
        }
    }

    let mut all = vec![];
    merge(
        [&coordinator, &deliveries(0), &deliveries(1)],
        &mut vec![],
        &mut all,
    );
    assert_eq!(all.len(), 210);
    assert_eq!(all.iter().collect::<HashSet<_>>().len(), 210);
    all
}

#[derive(Clone, Copy, Debug)]
enum Mutation {
    Set,
    Left,
    Right,
}

impl Mutation {
    fn request(self, client: usize) -> Args {
        let name = match self {
            Self::Set => "SET",
            Self::Left => "LPUSH",
            Self::Right => "RPUSH",
        };
        // A router can keep its original epoch when the key migrates.
        let mut op = words(&[
            "OP",
            "1",
            ["101", "202"][client],
            "1",
            name,
            KEY,
            ITEMS[client][0],
        ]);
        if !matches!(self, Self::Set) {
            op.push(ITEMS[client][1].as_bytes().to_vec());
        }
        op
    }
}

#[derive(Clone, Debug)]
enum Value {
    Missing,
    String(&'static str),
    List(Vec<&'static str>),
}

impl Value {
    fn seed(&self, donor: &Storage) {
        match self {
            Self::Missing => {}
            Self::String(s) => assert_eq!(donor.handle(words(&["DO", "1", "SET", KEY, s])), ok()),
            Self::List(items) => {
                let mut push = words(&["DO", "1", "RPUSH", KEY]);
                push.extend(words(items));
                assert_eq!(donor.handle(push), Frame::Integer(items.len() as i64));
            }
        }
    }

    // The reference state knows Redis commands, but nothing about shards or snapshots.
    fn apply(&mut self, mutation: Mutation, client: usize) -> Frame {
        let [first, second] = ITEMS[client];
        if matches!(mutation, Mutation::Set) {
            *self = Self::String(first);
            return ok();
        }
        if matches!(self, Self::Missing) {
            *self = Self::List(vec![]);
        }
        let Self::List(list) = self else {
            return err("WRONGTYPE Operation against a key holding the wrong kind of value");
        };
        match mutation {
            Mutation::Right => list.extend([first, second]),
            Mutation::Left => drop(list.splice(0..0, [second, first])),
            Mutation::Set => unreachable!(),
        }
        Frame::Integer(list.len() as i64)
    }

    fn check(
        &self,
        nodes: &[Storage; 2],
        owner: Option<usize>,
        history: &History<'_>,
        step: &Step,
    ) {
        for (i, node) in nodes.iter().enumerate() {
            let (read, expected) = if Some(i) != owner {
                (words(&["DO", "1", "EXISTS", KEY]), err("REFUSED"))
            } else {
                match self {
                    Self::Missing => (words(&["DO", "1", "GET", KEY]), Frame::Null),
                    Self::String(s) => (words(&["DO", "1", "GET", KEY]), bulk(*s)),
                    Self::List(items) => (
                        words(&["DO", "1", "LRANGE", KEY, "0", "-1"]),
                        Frame::Array(items.iter().copied().map(bulk).collect()),
                    ),
                }
            };
            assert_eq!(
                node.handle(read),
                expected,
                "{history:?}, node {i} after {step:?}"
            );
        }
    }
}

#[derive(Debug)]
struct History<'a> {
    initial: &'a Value,
    ops: [Mutation; 2],
    steps: &'a [Step],
    // Bit 2*client + attempt chooses a destination (0 for A, 1 for B).
    targets: u8,
}

impl History<'_> {
    fn run(&self) {
        use Step::*;
        let nodes = [Storage::new(false), Storage::new(false)];
        assert_eq!(nodes[0].handle(words(&["TAKE", "1", "0", "0", ""])), ok());
        self.initial.seed(&nodes[0]);
        let mut value = self.initial.clone();
        let mut receipts: [Option<Frame>; 2] = [None, None];
        let requests = [self.ops[0].request(0), self.ops[1].request(1)];
        let mut owner = Some(0);
        let mut snapshot = None;
        for &step in self.steps {
            match step {
                Give => {
                    let reply = nodes[0].handle(words(&["GIVE", "2", "0", "0"]));
                    let Frame::BulkString(data) = reply else {
                        panic!("GIVE returned {reply:?}: {self:?}");
                    };
                    snapshot = Some(data);
                    owner = None;
                }
                Take => {
                    let mut args = words(&["TAKE", "2", "0", "0"]);
                    args.push(snapshot.take().expect("GIVE precedes TAKE").to_vec());
                    assert_eq!(nodes[1].handle(args), ok(), "{self:?}");
                    owner = Some(1);
                }
                Forget => assert_eq!(
                    nodes[0].handle(words(&["FORGET", "2", "0", "0"])),
                    ok(),
                    "{self:?}"
                ),
                Deliver { client, attempt } => {
                    let target = usize::from((self.targets >> (2 * client + attempt)) & 1);
                    let expected = if Some(target) == owner {
                        receipts[client]
                            .get_or_insert_with(|| value.apply(self.ops[client], client))
                            .clone()
                    } else {
                        err("REFUSED")
                    };
                    assert_eq!(
                        nodes[target].handle(requests[client].clone()),
                        expected,
                        "{self:?}, {step:?}"
                    );
                }
            }
            value.check(&nodes, owner, self, &step);
        }

        // A client whose deliveries were both refused eventually reaches B. A client
        // whose reply was lost must receive its original reply even after the other write.
        for client in [0, 1, 0, 1] {
            let expected =
                receipts[client].get_or_insert_with(|| value.apply(self.ops[client], client));
            assert_eq!(
                nodes[1].handle(requests[client].clone()),
                *expected,
                "{self:?}, final retry {client}"
            );
            value.check(&nodes, Some(1), self, &Deliver { client, attempt: 2 });
        }
        assert_eq!(
            nodes[0].handle(words(&["COUNT"])),
            Frame::Integer(0),
            "{self:?}"
        );
        assert_eq!(
            nodes[1].handle(words(&["COUNT"])),
            Frame::Integer(1),
            "{self:?}"
        );
    }
}

fn check_all(initial: Value) {
    let choices = [Mutation::Set, Mutation::Left, Mutation::Right];
    let mut histories = 0;
    for steps in schedules() {
        for first in choices {
            for second in choices {
                for targets in 0..16 {
                    History {
                        initial: &initial,
                        ops: [first, second],
                        steps: &steps,
                        targets,
                    }
                    .run();
                    histories += 1;
                }
            }
        }
    }
    assert_eq!(histories, 30_240);
}

#[test]
fn two_clients_migrate_a_missing_key() {
    check_all(Value::Missing);
}

#[test]
fn two_clients_migrate_a_string() {
    check_all(Value::String("original"));
}

#[test]
fn two_clients_migrate_a_list() {
    check_all(Value::List(vec!["original"]));
}
