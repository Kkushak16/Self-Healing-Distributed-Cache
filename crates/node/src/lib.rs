//! Serves one cache over TCP.

use bytes::{Buf, BytesMut};
use cache_core::{cache::Cache, resp};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::{self, AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;

const READ_SIZE: usize = 16 * 1024;
/// Replies are sent once this much is waiting, so a client that does not read cannot make the
/// server buffer without limit.
const FLUSH_SIZE: usize = 64 * 1024;

/// Accepts clients until the task is dropped.
pub async fn serve(listener: TcpListener, cache: Arc<Cache>, max_clients: usize) {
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
        let cache = Arc::clone(&cache);
        tokio::spawn(async move {
            // An I/O error here only means that this client is gone.
            let _ = client(stream, &cache).await;
            drop(slot);
        });
    }
}

async fn client(mut stream: TcpStream, cache: &Cache) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let mut input = BytesMut::new();
    let mut output = Vec::new();
    loop {
        input.reserve(READ_SIZE);
        if stream.read_buf(&mut input).await? == 0 {
            return Ok(());
        }
        let mut now = now_ms();
        let mut used = 0;
        loop {
            match resp::parse(&input[used..]) {
                Ok(None) => break,
                Ok(Some(command)) => {
                    cache.execute(&command.args, now, &mut output);
                    used += command.used;
                }
                Err(error) => {
                    resp::error(&mut output, error.message());
                    stream.write_all(&output).await?;
                    return stream.shutdown().await;
                }
            }
            if output.len() >= FLUSH_SIZE {
                stream.write_all(&output).await?;
                output.clear();
                now = now_ms();
            }
        }
        input.advance(used);
        stream.write_all(&output).await?;
        output.clear();
        // Do not let an idle connection keep the memory of one large command.
        output.shrink_to(FLUSH_SIZE);
        if input.is_empty() && input.capacity() > FLUSH_SIZE {
            input = BytesMut::new();
        }
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("the system clock is set after 1970")
        .as_millis() as u64
}
