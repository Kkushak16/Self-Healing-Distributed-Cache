use cache_core::cache::Cache;
use cache_core::map::ShardMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

async fn start(max_clients: usize) -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let map = ShardMap::new(vec!["127.0.0.1:1".parse().unwrap()]).unwrap();
    let memory = Cache::min_memory(&map);
    let cache = Arc::new(Cache::new(map, 0, memory, 1));
    tokio::spawn(cache_node::serve(listener, cache, max_clients));
    address
}

async fn expect(stream: &mut TcpStream, reply: &[u8]) {
    let mut got = vec![0; reply.len()];
    timeout(Duration::from_secs(10), stream.read_exact(&mut got))
        .await
        .expect("a reply in time")
        .unwrap();
    assert_eq!(
        got.escape_ascii().to_string(),
        reply.escape_ascii().to_string()
    );
}

async fn expect_closed(stream: &mut TcpStream) {
    let read = timeout(Duration::from_secs(10), stream.read(&mut [0; 1])).await;
    assert_eq!(read.expect("closed in time").unwrap_or(0), 0);
}

#[tokio::test]
async fn pipelined_and_split_commands_get_replies_in_order() {
    let mut stream = TcpStream::connect(start(8).await).await.unwrap();
    stream.set_nodelay(true).unwrap();
    let input = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$2\r\n\r\n\r\n*2\r\n$3\r\nGET\r\n$1\r\nk\r\n*1\r\n$4\r\nPING\r\n";
    let replies = b"+OK\r\n$2\r\n\r\n\r\n+PONG\r\n";
    stream.write_all(input).await.unwrap();
    expect(&mut stream, replies).await;
    for byte in input {
        stream.write_all(&[*byte]).await.unwrap();
        tokio::task::yield_now().await;
    }
    expect(&mut stream, replies).await;
}

#[tokio::test]
async fn a_protocol_error_is_reported_and_closes_only_that_client() {
    let address = start(8).await;
    let mut bad = TcpStream::connect(address).await.unwrap();
    let mut good = TcpStream::connect(address).await.unwrap();
    bad.write_all(b"GET / HTTP/1.1\r\n").await.unwrap();
    expect(&mut bad, b"-ERR Protocol error: expected '*'\r\n").await;
    expect_closed(&mut bad).await;
    good.write_all(b"*1\r\n$4\r\nPING\r\n").await.unwrap();
    expect(&mut good, b"+PONG\r\n").await;
}

#[tokio::test]
async fn clients_over_the_limit_are_refused_until_one_leaves() {
    let address = start(1).await;
    let mut first = TcpStream::connect(address).await.unwrap();
    first.write_all(b"*1\r\n$4\r\nPING\r\n").await.unwrap();
    expect(&mut first, b"+PONG\r\n").await;
    let mut second = TcpStream::connect(address).await.unwrap();
    expect(&mut second, b"-ERR max number of clients reached\r\n").await;
    expect_closed(&mut second).await;
    drop(first);
    for _ in 0..100 {
        let mut third = TcpStream::connect(address).await.unwrap();
        let _ = third.write_all(b"*1\r\n$4\r\nPING\r\n").await;
        let mut first_byte = [0; 1];
        if matches!(third.read(&mut first_byte).await, Ok(1)) && first_byte == *b"+" {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the slot was never freed");
}

#[tokio::test]
async fn large_values_survive_a_client_that_reads_late() {
    let mut stream = TcpStream::connect(start(8).await).await.unwrap();
    let value: Vec<u8> = (0..1 << 20).map(|i: u32| (i % 251) as u8).collect();
    let mut set = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1048576\r\n".to_vec();
    set.extend_from_slice(&value);
    set.extend_from_slice(b"\r\n");
    stream.write_all(&set).await.unwrap();
    expect(&mut stream, b"+OK\r\n").await;
    stream
        .write_all(&b"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n".repeat(20))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let mut reply = b"$1048576\r\n".to_vec();
    reply.extend_from_slice(&value);
    reply.extend_from_slice(b"\r\n");
    for _ in 0..20 {
        expect(&mut stream, &reply).await;
    }
}
