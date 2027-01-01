//! Serves one cache over TCP.

mod clock;
pub mod cluster;
mod peer;
mod raft;

use bytes::{Buf, BytesMut};
use cache_core::cache::{Cache, Session};
use cache_core::resp;
use cluster::Replicators;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{self, AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio::time::{Instant, timeout_at};

const READ_SIZE: usize = 16 * 1024;
/// Replies are sent once this much is waiting, so a client that does not read cannot make the
/// server buffer without limit.
const FLUSH_SIZE: usize = 64 * 1024;
/// A `WAIT` ends after this time, even if the client asked for more. Nobody reads from the
/// connection until then, so a client that left would keep its place for ever.
const MAX_WAIT: Duration = Duration::from_secs(60);
/// A `WAIT` also looks this often, because not every change of a shard wakes it.
const LOOK_AGAIN: Duration = Duration::from_millis(20);

/// Accepts clients until the task is dropped.
pub async fn serve(
    listener: TcpListener,
    cache: Arc<Cache>,
    replicators: Arc<Replicators>,
    max_clients: usize,
) {
    let slots = Arc::new(Semaphore::new(max_clients));
    loop {
        let mut stream = match listener.accept().await {
            Ok((stream, _)) => stream,
            Err(error) => {
                // Usually out of file descriptors: wait for some clients to leave.
                eprintln!("accept failed: {error}");
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
        };
        let Ok(slot) = Arc::clone(&slots).try_acquire_owned() else {
            // A new socket has room for this, so it does not wait for the client.
            let _ = stream.try_write(b"-ERR max number of clients reached\r\n");
            let _ = stream.shutdown().await;
            continue;
        };
        let (cache, replicators) = (Arc::clone(&cache), Arc::clone(&replicators));
        tokio::spawn(async move {
            // An I/O error here only means that this client is gone.
            let _ = client(stream, &cache, &replicators).await;
            drop(slot);
        });
    }
}

async fn client(mut stream: TcpStream, cache: &Cache, replicators: &Replicators) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let mut input = BytesMut::new();
    let mut output = Vec::new();
    let mut session = Session::default();
    loop {
        input.reserve(READ_SIZE);
        if stream.read_buf(&mut input).await? == 0 {
            return Ok(());
        }
        let mut used = 0;
        let mut more = true;
        while more {
            let now = cache.begin(clock::wall(), clock::mono());
            let mut error = None;
            while output.len() < FLUSH_SIZE && session.wait.is_none() {
                match resp::parse(&input[used..]) {
                    Ok(Some(command)) => {
                        cache.execute_in(&mut session, &command.args, &now, &mut output);
                        used += command.used;
                    }
                    Ok(None) => {
                        more = false;
                        break;
                    }
                    Err(bad) => {
                        error = Some(bad);
                        break;
                    }
                }
            }
            if cache.has_changes() {
                replicators.wake();
            }
            // This process may have been suspended since `begin`, and another node may serve the
            // shards now. Closing tells the client that the outcome is unknown.
            if !Cache::still_valid(&now, clock::mono()) {
                return Ok(());
            }
            if let Some(error) = error {
                resp::error(&mut output, error.message());
                stream.write_all(&output).await?;
                return stream.shutdown().await;
            }
            stream.write_all(&output).await?;
            output.clear();
            wait(cache, replicators, &mut session, &mut output).await?;
        }
        input.advance(used);
        // Do not let an idle connection keep the memory of one large command.
        output.shrink_to(FLUSH_SIZE);
        if input.is_empty() && input.capacity() > FLUSH_SIZE {
            input = BytesMut::new();
        }
    }
}

/// Finishes the session's `WAIT`, if it is in one. An error closes the connection.
async fn wait(
    cache: &Cache,
    replicators: &Replicators,
    session: &mut Session,
    output: &mut Vec<u8>,
) -> io::Result<()> {
    let Some(wait) = session.wait else {
        return Ok(());
    };
    let limit = match wait.ms {
        0 => MAX_WAIT,
        ms => MAX_WAIT.min(Duration::from_millis(ms)),
    };
    let end = Instant::now() + limit;
    loop {
        let mut confirmed = std::pin::pin!(replicators.confirmed());
        // From here on, no confirmation is missed.
        confirmed.as_mut().enable();
        let now = cache.begin(clock::wall(), clock::mono());
        let over = cache.answer_wait(session, &now, Instant::now() >= end, output);
        if !Cache::still_valid(&now, clock::mono()) {
            return Err(io::ErrorKind::TimedOut.into());
        }
        if over {
            return Ok(());
        }
        let _ = timeout_at(end.min(Instant::now() + LOOK_AGAIN), confirmed).await;
    }
}
