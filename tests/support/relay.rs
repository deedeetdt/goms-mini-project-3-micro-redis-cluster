//! A loopback relay that can hold one request or discard one completed reply.
use super::Port;
use micro_redis_cluster::wire::{Frame, rpc, serve_listener};
use std::{
    io,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{net::TcpListener, sync::oneshot, task::JoinHandle, time::timeout};

#[derive(PartialEq)]
enum Point {
    BeforeRequest,
    AfterReply,
}

struct Trap {
    command: &'static [u8],
    point: Point,
    entered: oneshot::Sender<Option<Frame>>,
    resume: oneshot::Receiver<()>,
}

impl Trap {
    async fn wait(self, reply: Option<Frame>) {
        let _ = self.entered.send(reply);
        let _ = self.resume.await;
    }
}

pub struct Gate {
    entered: oneshot::Receiver<Option<Frame>>,
    resume: oneshot::Sender<()>,
}

impl Gate {
    pub async fn reached(&mut self) -> Option<Frame> {
        timeout(Duration::from_secs(5), &mut self.entered)
            .await
            .expect("request never reached relay")
            .unwrap()
    }

    pub fn release(self) {
        self.resume.send(()).expect("relay stopped early");
    }
}

pub struct Relay {
    next: Arc<Mutex<Option<Trap>>>,
    task: JoinHandle<io::Result<()>>,
}

impl Relay {
    pub fn start(port: Port, backend: &str) -> Self {
        let next: Arc<Mutex<Option<Trap>>> = Arc::default();
        let pending = next.clone();
        let backend = backend.to_owned();
        port.0.set_nonblocking(true).unwrap();
        let listener = TcpListener::from_std(port.0).unwrap();
        let task = tokio::spawn(serve_listener(listener, move |mut conn| {
            let pending = pending.clone();
            let backend = backend.clone();
            async move {
                while let Some(args) = conn.receive().await? {
                    let mut trap = {
                        let mut next = pending.lock().unwrap();
                        next.take_if(|trap| trap.command == args[0])
                    };
                    if trap
                        .as_ref()
                        .is_some_and(|t| t.point == Point::BeforeRequest)
                    {
                        trap.take().unwrap().wait(None).await;
                    }
                    let reply = rpc(&backend, args).await?;
                    if let Some(trap) = trap {
                        trap.wait(Some(reply)).await;
                        return Ok(());
                    }
                    conn.send(&reply).await?;
                }
                Ok(())
            }
        }));
        Self { next, task }
    }

    fn arm(&self, command: &'static [u8], point: Point) -> Gate {
        let (entered, observed) = oneshot::channel();
        let (release, resume) = oneshot::channel();
        assert!(
            self.next
                .lock()
                .unwrap()
                .replace(Trap {
                    command,
                    point,
                    entered,
                    resume
                })
                .is_none()
        );
        Gate {
            entered: observed,
            resume: release,
        }
    }

    pub fn hold_request(&self, command: &'static [u8]) -> Gate {
        self.arm(command, Point::BeforeRequest)
    }

    pub fn drop_reply(&self, command: &'static [u8]) -> Gate {
        self.arm(command, Point::AfterReply)
    }
}

impl Drop for Relay {
    fn drop(&mut self) {
        self.task.abort();
    }
}
