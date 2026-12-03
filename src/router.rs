use crate::{
    coordinator::Routes,
    ring::hash,
    wire::{self, Args, Conn, Frame, bulk, err, ok, words},
};
use std::{collections::HashMap, io, sync::Arc, time::Duration};
use tokio::sync::RwLock;

#[derive(Default)]
struct Client {
    connections: HashMap<String, Conn>,
    session: Option<Vec<u8>>,
    sequence: u64,
}
struct Router {
    coordinator: String,
    cache: RwLock<Routes>,
}
fn decode_routes(reply: Frame) -> io::Result<Routes> {
    let Frame::BulkString(data) = reply else {
        return Err(io::Error::other("invalid routing reply"));
    };
    Ok(serde_json::from_slice(&data)?)
}
impl Router {
    async fn refresh(&self) -> io::Result<()> {
        let reply = wire::retry_rpc(&self.coordinator, words(&["ROUTES"])).await?;
        let new = decode_routes(reply)?;
        let mut cache = self.cache.write().await;
        if new.revision >= cache.revision {
            *cache = new
        };
        Ok(())
    }
    async fn forward(&self, args: Args, client: &mut Client) -> io::Result<Frame> {
        let h = hash(&args[1]);
        // One outstanding command per client connection. Reuse its identity
        // across every retry, including a retry after the old donor exits.
        let write_id = if matches!(
            args[0].to_ascii_uppercase().as_slice(),
            b"SET" | b"LPUSH" | b"RPUSH"
        ) {
            if client.session.is_none() {
                // A lost allocation reply only leaves an unused session ID.
                let Frame::BulkString(id) =
                    wire::retry_rpc(&self.coordinator, words(&["SESSION"])).await?
                else {
                    return Err(io::Error::other("coordinator refused session allocation"));
                };
                client.session = Some(id.to_vec());
            }
            client.sequence = client
                .sequence
                .checked_add(1)
                .ok_or(io::Error::other("request IDs exhausted"))?;
            Some((
                client.session.as_ref().unwrap().clone(),
                client.sequence.to_string().into_bytes(),
            ))
        } else {
            None
        };
        let pool = &mut client.connections;
        let mut refreshed = false;
        loop {
            let (epoch, owner) = {
                let c = self.cache.read().await;
                (c.epoch, c.ring.owner(h).map(str::to_owned))
            };
            if let Some(owner) = owner {
                if pool.get(&owner).is_some_and(Conn::idle_is_closed) {
                    pool.remove(&owner);
                }
                if !pool.contains_key(&owner) {
                    match Conn::connect(&owner).await {
                        Ok(conn) => {
                            pool.insert(owner.clone(), conn);
                        }
                        Err(_) => {
                            // The address may have left and rejoined while routes
                            // were refreshed. No request was sent on this socket.
                            self.refresh().await?;
                            tokio::time::sleep(Duration::from_millis(5)).await;
                            continue;
                        }
                    }
                }
                let mut request = if let Some((session, seq)) = &write_id {
                    let mut op = words(&["OP", &epoch.to_string()]);
                    op.push(session.clone());
                    op.push(seq.clone());
                    op
                } else {
                    words(&["DO", &epoch.to_string()])
                };
                request.extend_from_slice(&args);
                // An interrupted reply leaves the effect unknown. Reads can be
                // repeated, and an OP receipt moves with the key across donors.
                let result = pool.get_mut(&owner).unwrap().call(request).await;
                let reply = match result {
                    Ok(v) => v,
                    Err(_) => {
                        pool.remove(&owner);
                        self.refresh().await?;
                        continue;
                    }
                };
                if !matches!(&reply,Frame::Error(e) if e.as_bytes()==b"REFUSED") {
                    return Ok(reply);
                }
            } else if refreshed {
                return Ok(err("ERR cluster has no storage nodes"));
            }
            if refreshed {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            self.refresh().await?;
            refreshed = true;
        }
    }
    async fn handle(&self, args: Args, client: &mut Client) -> io::Result<Frame> {
        let cmd = args[0].to_ascii_uppercase();
        let wrong = || err("ERR wrong number of arguments");
        match cmd.as_slice() {
            b"PING" => Ok(match &args[1..] {
                [] => Frame::SimpleString("PONG".into()),
                [v] => bulk(v.clone()),
                _ => wrong(),
            }),
            b"SELECT" => Ok(match &args[1..] {
                [v] if v == b"0" => ok(),
                [_] => err("ERR DB index is out of range"),
                _ => wrong(),
            }),
            b"EXISTS" if args.len() > 1 => {
                let mut total = 0;
                for key in args.into_iter().skip(1) {
                    match self.forward(vec![cmd.clone(), key], client).await? {
                        Frame::Integer(n) => total += n,
                        other => return Ok(other),
                    }
                }
                Ok(Frame::Integer(total))
            }
            b"GET" | b"SET" | b"LPUSH" | b"RPUSH" | b"LRANGE" | b"LLEN" if args.len() > 1 => {
                self.forward(args, client).await
            }
            b"GET" | b"SET" | b"LPUSH" | b"RPUSH" | b"LRANGE" | b"LLEN" | b"EXISTS" => Ok(wrong()),
            _ => Ok(err("ERR unknown command")),
        }
    }
}
pub async fn listen(addr: &str, coordinator: String) -> io::Result<()> {
    let initial = wire::rpc(&coordinator, words(&["ROUTES"])).await?;
    let router = Arc::new(Router {
        coordinator,
        cache: RwLock::new(decode_routes(initial)?),
    });
    wire::serve(addr, move |mut conn| {
        let router = router.clone();
        async move {
            let mut client = Client::default();
            while let Some(args) = conn.receive().await? {
                let reply = router
                    .handle(args, &mut client)
                    .await
                    .unwrap_or_else(|e| err(&format!("ERR {e}")));
                conn.send(&reply).await?;
            }
            Ok(())
        }
    })
    .await
}
