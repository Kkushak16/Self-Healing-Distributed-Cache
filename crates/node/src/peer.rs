//! Messages between nodes: a 4-byte length, a version byte, then `postcard`.

use crate::raft::{RaftReply, RaftRequest};
use cache_core::cache::{Append, Have};
use cache_core::control::{Grant, Renew};
use cache_core::map::{Node, PEER_PORT_OFFSET};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::io::{Error, ErrorKind, Result};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

/// Goes up when any message changes. Nodes with different versions do not talk to each other.
pub const VERSION: u8 = 3;
/// The largest message is a batch of changes, about 2 MiB.
const MAX_FRAME: usize = 8 << 20;

#[derive(Serialize, Deserialize)]
pub enum Request {
    Renew(Renew),
    Append(Vec<Append>),
    Raft(RaftRequest),
    /// Shows how long a request takes here.
    Probe,
}

#[derive(Serialize, Deserialize)]
pub enum Reply {
    /// `None` if this node does not lead the control group, or refuses.
    Grant(Option<Grant>),
    Have(Vec<Have>),
    Raft(RaftReply),
    Probed,
    Failed,
}

fn invalid(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Error {
    Error::new(ErrorKind::InvalidData, error)
}

pub async fn write(stream: &mut TcpStream, message: &impl Serialize) -> Result<()> {
    let mut frame = vec![0, 0, 0, 0, VERSION];
    frame = postcard::to_extend(message, frame).map_err(invalid)?;
    let len = u32::try_from(frame.len() - 4).map_err(invalid)?;
    frame[..4].copy_from_slice(&len.to_le_bytes());
    stream.write_all(&frame).await
}

pub async fn read<T: DeserializeOwned>(stream: &mut TcpStream) -> Result<T> {
    let len = stream.read_u32_le().await? as usize;
    if len > MAX_FRAME {
        return Err(invalid("message too large"));
    }
    let mut frame = vec![0; len];
    stream.read_exact(&mut frame).await?;
    match frame.split_first() {
        Some((&VERSION, message)) => postcard::from_bytes(message).map_err(invalid),
        _ => Err(invalid("another protocol version")),
    }
}

/// The address on which a node listens to other nodes.
pub fn address(node: &Node) -> (String, u16) {
    (node.host.clone(), node.port + PEER_PORT_OFFSET)
}

/// A connection to one node, opened when needed.
pub struct Link {
    address: (String, u16),
    stream: Option<TcpStream>,
}

impl Link {
    pub fn new(node: &Node) -> Self {
        Self {
            address: address(node),
            stream: None,
        }
    }

    pub async fn call(&mut self, request: &Request, limit: Duration) -> Result<Reply> {
        // Taken out, so that a call that fails or is cancelled half-way also ends the connection.
        // Its reply would otherwise be read as the reply to the next call.
        let stream = self.stream.take();
        let call = async {
            let mut stream = match stream {
                Some(stream) => stream,
                None => {
                    let stream = TcpStream::connect(&self.address).await?;
                    stream.set_nodelay(true)?;
                    stream
                }
            };
            write(&mut stream, request).await?;
            let reply = read(&mut stream).await?;
            Ok::<_, Error>((stream, reply))
        };
        let (stream, reply) = timeout(limit, call).await??;
        self.stream = Some(stream);
        Ok(reply)
    }
}
