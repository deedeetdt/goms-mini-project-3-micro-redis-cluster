use crate::{
    ring::Ring,
    wire::{self, Args, Frame, bulk, err, ok, words},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    io,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};
use tokio::sync::{Mutex, RwLock};

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct Routes {
    pub epoch: u64,
    pub revision: u64,
    pub ring: Ring,
}
#[derive(Default)]
struct State {
    routes: Routes,
    nodes: Vec<String>,
    progress: String,
    extra: Option<String>,
}
pub struct Coordinator {
    state: RwLock<State>,
    changes: Mutex<()>,
    vnodes: usize,
    next_session: AtomicU64,
}

fn checked(addr: &str, reply: io::Result<Frame>) -> Result<Frame, String> {
    match reply.map_err(|e| format!("{addr}: {e}"))? {
        Frame::Error(e) => Err(e.to_string()),
        reply => Ok(reply),
    }
}
async fn transfer_rpc(addr: &str, args: Args) -> Result<Frame, String> {
    checked(addr, wire::retry_rpc(addr, args).await)
}
impl Coordinator {
    pub async fn listen(addr: &str, vnodes: usize) -> io::Result<()> {
        if vnodes == 0 {
            return Err(io::Error::other("vnodes must be positive"));
        }
        let coordinator = Arc::new(Self {
            state: Default::default(),
            changes: Default::default(),
            vnodes,
            next_session: AtomicU64::new(1),
        });
        wire::serve(addr, move |mut conn| {
            let me = coordinator.clone();
            async move {
                while let Some(args) = conn.receive().await? {
                    let reply = me.handle(args).await.unwrap_or_else(|e| err(&e));
                    conn.send(&reply).await?
                }
                Ok(())
            }
        })
        .await
    }
    async fn handle(&self, args: Args) -> Result<Frame, String> {
        match args.as_slice() {
            [cmd] if cmd == b"SESSION" => {
                let id = self
                    .next_session
                    .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
                    .map_err(|_| "session IDs exhausted")?;
                Ok(bulk(id.to_string()))
            }
            [cmd] if cmd == b"ROUTES" => Ok(bulk(
                serde_json::to_vec(&self.state.read().await.routes).map_err(|e| e.to_string())?,
            )),
            [cmd] if cmd == b"status" => {
                let (epoch, nodes, progress) = {
                    let s = self.state.read().await;
                    (
                        s.routes.epoch,
                        s.nodes
                            .iter()
                            .chain(s.extra.iter())
                            .cloned()
                            .collect::<BTreeSet<_>>(),
                        s.progress.clone(),
                    )
                };
                let mut report = format!(
                    "epoch {epoch}\nprogress {}\n",
                    if progress.is_empty() {
                        "idle"
                    } else {
                        &progress
                    }
                );
                for node in nodes {
                    match wire::rpc(&node, words(&["COUNT"])).await {
                        Ok(Frame::Integer(n)) => report += &format!("{node} keys {n}\n"),
                        _ => report += &format!("{node} count unavailable\n"),
                    }
                }
                Ok(bulk(report))
            }
            [cmd, addr] if cmd == b"add-node" || cmd == b"remove-node" => {
                let addr = std::str::from_utf8(addr).map_err(|_| "invalid address")?;
                self.change(addr, cmd == b"add-node").await?;
                Ok(ok())
            }
            _ => Err("unknown control command".into()),
        }
    }
    async fn change(&self, addr: &str, add: bool) -> Result<(), String> {
        let _guard = self
            .changes
            .try_lock()
            .map_err(|_| "membership change busy")?;
        let (old, mut nodes, epoch) = {
            let s = self.state.read().await;
            if !s.progress.is_empty() {
                return Err(format!("previous change incomplete: {}", s.progress));
            }
            (s.routes.ring.clone(), s.nodes.clone(), s.routes.epoch + 1)
        };
        if add {
            if nodes.iter().any(|n| n == addr) {
                return Err("already a member".into());
            }
            let ready = wire::rpc(addr, words(&["READY"])).await;
            if checked(addr, ready)? != ok() {
                return Err("node must be empty and unowned".into());
            }
            nodes.push(addr.to_owned());
        } else {
            if !nodes.iter().any(|n| n == addr) {
                return Err("unknown member".into());
            }
            if nodes.len() == 1 {
                return Err("cannot remove final storage node".into());
            }
            nodes.retain(|n| n != addr);
        }
        nodes.sort();
        let next = Ring::new(&nodes, self.vnodes)?;
        let intervals = old.intervals(&next);
        let moving: Vec<_> = intervals
            .iter()
            .copied()
            .filter(|&(_, hi)| old.owner(hi) != next.owner(hi))
            .collect();
        {
            let mut s = self.state.write().await;
            s.progress = format!("transferring 0/{} intervals", moving.len());
            if add {
                s.extra = Some(addr.into())
            }
            // Split the old routing table at all new boundaries before any cutover.
            for &(_, hi) in &intervals {
                if let Some(owner) = old.owner(hi) {
                    s.routes.ring.points.insert(hi, owner.into());
                }
            }
            s.routes.epoch = epoch;
            s.routes.revision += 1;
        }
        for (i, &(lo, hi)) in moving.iter().enumerate() {
            let epoch = epoch.to_string();
            let lower = lo.to_string();
            let upper = hi.to_string();
            let donor = old.owner(hi);
            let payload = if let Some(donor) = donor {
                match transfer_rpc(donor, words(&["GIVE", &epoch, &lower, &upper])).await? {
                    Frame::BulkString(b) => b.to_vec(),
                    _ => return Err("invalid snapshot reply".into()),
                }
            } else {
                Vec::new()
            };
            let receiver = next.owner(hi).ok_or("empty target ring")?;
            let mut take = words(&["TAKE", &epoch, &lower, &upper]);
            take.push(payload);
            if transfer_rpc(receiver, take).await? != ok() {
                return Err("receiver did not confirm import".into());
            }
            {
                let mut s = self.state.write().await;
                s.routes.ring.points.insert(hi, receiver.into());
                s.routes.revision += 1;
                s.progress = format!("transferred {}/{} intervals", i + 1, moving.len());
            }
            if let Some(donor) = donor {
                let forget = words(&["FORGET", &epoch, &lower, &upper]);
                if transfer_rpc(donor, forget).await? != ok() {
                    return Err("donor did not confirm export cleanup".into());
                }
            }
        }
        let mut s = self.state.write().await;
        s.routes.ring = next;
        s.routes.revision += 1;
        s.nodes = nodes;
        s.extra = None;
        s.progress.clear();
        Ok(())
    }
}
