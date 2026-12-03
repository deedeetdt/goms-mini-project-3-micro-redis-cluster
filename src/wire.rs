//! RESP2 connections shared by the client-facing and internal TCP protocols.
use bytes::{Buf, BytesMut};
pub use redis_protocol::resp2::types::BytesFrame as Frame;
use redis_protocol::resp2::{decode::decode_bytes_mut, encode::encode_bytes, types::Resp2Frame};
use redis_protocol::resp2::{decode::decode_range, types::RangeFrame};
use std::{future::Future, io, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
pub type Args = Vec<Vec<u8>>;
pub fn ok() -> Frame {
    Frame::SimpleString("OK".into())
}
pub fn err(s: &str) -> Frame {
    Frame::Error(s.replace(['\r', '\n'], " ").into())
}
pub fn bulk(v: impl Into<bytes::Bytes>) -> Frame {
    Frame::BulkString(v.into())
}
pub fn words(strings: &[&str]) -> Args {
    strings.iter().map(|s| s.as_bytes().to_vec()).collect()
}
pub struct Conn {
    stream: TcpStream,
    buffer: BytesMut,
}
impl Conn {
    fn new(stream: TcpStream) -> io::Result<Self> {
        stream.set_nodelay(true)?;
        Ok(Self {
            stream,
            buffer: BytesMut::new(),
        })
    }
    pub async fn connect(addr: &str) -> io::Result<Self> {
        Self::new(TcpStream::connect(addr).await?)
    }
    async fn read(&mut self) -> io::Result<Option<Frame>> {
        loop {
            if let Some((frame, ..)) = decode_bytes_mut(&mut self.buffer)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?
            {
                return Ok(Some(frame));
            }
            if self.stream.read_buf(&mut self.buffer).await? == 0 {
                return if self.buffer.is_empty() {
                    Ok(None)
                } else {
                    Err(io::ErrorKind::UnexpectedEof.into())
                };
            }
        }
    }
    pub async fn receive(&mut self) -> io::Result<Option<Args>> {
        loop {
            if let Some((args, consumed)) = decode_request(&self.buffer)? {
                self.buffer.advance(consumed);
                return Ok(Some(args));
            }
            if self.stream.read_buf(&mut self.buffer).await? == 0 {
                return if self.buffer.is_empty() {
                    Ok(None)
                } else {
                    Err(io::ErrorKind::UnexpectedEof.into())
                };
            }
        }
    }
    pub async fn send(&mut self, f: &Frame) -> io::Result<()> {
        let mut data = vec![0; f.encode_len(false)];
        let len = encode_bytes(&mut data, f, false)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        self.stream.write_all(&data[..len]).await
    }
    pub async fn call(&mut self, args: Args) -> io::Result<Frame> {
        self.exchange(&Frame::Array(args.into_iter().map(bulk).collect()))
            .await
    }
    async fn exchange(&mut self, request: &Frame) -> io::Result<Frame> {
        self.send(request).await?;
        self.read()
            .await?
            .ok_or(io::ErrorKind::UnexpectedEof.into())
    }
    // Idle pooled connections have no response pending. EOF is safe to
    // recover from here because no bytes for the new request have been sent.
    pub fn idle_is_closed(&self) -> bool {
        !matches!(self.stream.try_read(&mut [0]),Err(e) if e.kind()==io::ErrorKind::WouldBlock)
    }
}
pub async fn rpc(addr: &str, args: Args) -> io::Result<Frame> {
    Conn::connect(addr).await?.call(args).await
}
/// Only for RPCs whose caller can safely replay an ambiguously completed request.
pub async fn retry_rpc(addr: &str, args: Args) -> io::Result<Frame> {
    let request = Frame::Array(args.into_iter().map(bulk).collect());
    let mut delay = Duration::from_millis(2);
    loop {
        let result = async { Conn::connect(addr).await?.exchange(&request).await }.await;
        match result {
            Err(e)
                if !matches!(
                    e.kind(),
                    io::ErrorKind::InvalidData | io::ErrorKind::InvalidInput
                ) =>
            {
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(Duration::from_millis(100));
            }
            other => return other,
        }
    }
}
pub async fn serve<F, Fut>(addr: &str, handle: F) -> io::Result<()>
where
    F: Fn(Conn) -> Fut,
    Fut: Future<Output = io::Result<()>> + Send + 'static,
{
    serve_listener(TcpListener::bind(addr).await?, handle).await
}

pub async fn serve_listener<F, Fut>(listener: TcpListener, handle: F) -> io::Result<()>
where
    F: Fn(Conn) -> Fut,
    Fut: Future<Output = io::Result<()>> + Send + 'static,
{
    loop {
        let stream = match listener.accept().await {
            Ok((stream, _)) => stream,
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::Interrupted
                        | io::ErrorKind::ConnectionAborted
                        | io::ErrorKind::ConnectionReset
                ) =>
            {
                continue;
            }
            Err(e) => return Err(e),
        };
        let conn = match Conn::new(stream) {
            Ok(conn) => conn,
            Err(e) => {
                eprintln!("connection setup: {e}");
                continue;
            }
        };
        let task = handle(conn);
        tokio::spawn(async move {
            if let Err(e) = task.await {
                eprintln!("connection: {e}");
            }
        });
    }
}
fn decode_request(buffer: &[u8]) -> io::Result<Option<(Vec<Vec<u8>>, usize)>> {
    let Some((frame, consumed)) = decode_range(buffer).map_err(io::Error::other)? else {
        return Ok(None);
    };

    let RangeFrame::Array(parts) = frame else {
        return Err(invalid_request());
    };
    if parts.is_empty() {
        return Err(invalid_request());
    }

    let mut arguments = Vec::with_capacity(parts.len());
    for part in parts {
        let RangeFrame::BulkString((start, end)) = part else {
            return Err(invalid_request());
        };
        // redis-protocol 6 consumes two trailer bytes without checking CRLF.
        if buffer.get(end..end + 2) != Some(b"\r\n") {
            return Err(invalid_request());
        }
        // Copy each argument into its own vector, so the connection can safely
        // remove the original request bytes from its buffer afterward.
        let argument_bytes = buffer[start..end].to_vec();
        arguments.push(argument_bytes);
    }
    Ok(Some((arguments, consumed)))
}

fn invalid_request() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "expected an array of bulk strings",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn partial_request_needs_more_bytes() {
        let request = b"*1\r\n$4\r\nPING\r\n";
        for end in 0..request.len() {
            assert!(decode_request(&request[..end]).unwrap().is_none());
        }
        let (arguments, consumed) = decode_request(request).unwrap().unwrap();
        assert_eq!(arguments, vec![b"PING".to_vec()]);
        assert_eq!(consumed, request.len());
    }

    #[test]
    fn bulk_strings_preserve_binary_and_empty_arguments() {
        let request = b"*3\r\n$4\r\nPING\r\n$3\r\n\x00\xff\n\r\n$0\r\n\r\n";
        let (arguments, _) = decode_request(request).unwrap().unwrap();
        assert_eq!(arguments[1], b"\x00\xff\n");
        assert!(arguments[2].is_empty());
    }

    #[test]
    fn malformed_requests_are_errors() {
        for request in [
            &b"?oops\r\n"[..],
            b"*1\r\n$-2\r\n",
            b"*1\r\n$nope\r\n",
            b"*1\r\n$4\r\nPINGxx",
            b"*0\r\n",
            b"+PING\r\n",
            b"*1\r\n:1\r\n",
            b"*1\r\n$-1\r\n",
        ] {
            assert!(decode_request(request).is_err(), "accepted {request:?}");
        }
    }
}
