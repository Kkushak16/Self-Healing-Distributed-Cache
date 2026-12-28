use cache_core::cache::Cache;
use cache_core::map::ShardMap;
use std::hash::{BuildHasher, RandomState};
use std::process::ExitCode;
use std::sync::Arc;
use tokio::net::TcpListener;

const USAGE: &str = "usage: cache-node [options]
  --listen ADDRESS     where to accept clients (default 127.0.0.1:6379)
  --announce ADDRESS   the address clients should use, if it differs from --listen
  --nodes LIST         all nodes of the cluster, separated by commas (default: only this node)
                       Every node needs the same list in the same order.
  --memory-mb N        memory for stored data (default 256). Use the same on every node.
  --max-clients N      most clients at once (default 1024)

There is no authentication. Listen only on a private address.";

struct Options {
    listen: String,
    map: ShardMap,
    me: usize,
    memory: usize,
    max_clients: usize,
}

fn options(mut args: impl Iterator<Item = String>) -> Result<Options, String> {
    let mut listen = "127.0.0.1:6379".to_string();
    let (mut announce, mut nodes) = (None, None);
    let (mut memory_mb, mut max_clients) = (256, 1024);
    while let Some(name) = args.next() {
        let value = args.next().ok_or(format!("{name} needs a value"))?;
        let number = || {
            value
                .parse::<usize>()
                .map_err(|_| format!("{name} needs a whole number, not {value}"))
        };
        match name.as_str() {
            "--listen" => listen = value,
            "--announce" => announce = Some(value),
            "--nodes" => nodes = Some(value),
            "--memory-mb" => memory_mb = number()?,
            "--max-clients" => max_clients = number()?,
            _ => return Err(format!("unknown option {name}")),
        }
    }

    let announce = announce.unwrap_or_else(|| listen.clone());
    let nodes = nodes.unwrap_or_else(|| announce.clone());
    let map = ShardMap::new(nodes.split(',').map(str::parse).collect::<Result<_, _>>()?)?;
    let me = map
        .position(&announce.parse()?)
        .ok_or(format!("this node, {announce}, is not in --nodes"))?;
    let min = Cache::min_memory(&map).div_ceil(1 << 20);
    if !(min..1 << 30).contains(&memory_mb) {
        return Err(format!("--memory-mb must be at least {min}"));
    }
    if !(1..=1 << 20).contains(&max_clients) {
        return Err("--max-clients must be between 1 and 1048576".into());
    }
    Ok(Options {
        listen,
        map,
        me,
        memory: memory_mb << 20,
        max_clients,
    })
}

fn main() -> ExitCode {
    let options = match options(std::env::args().skip(1)) {
        Ok(options) => options,
        Err(message) => {
            eprintln!("{message}\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    let seed = RandomState::new().hash_one(0);
    let cache = Arc::new(Cache::new(options.map, options.me, options.memory, seed));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("the runtime starts");
    runtime.block_on(async {
        match TcpListener::bind(&options.listen).await {
            Ok(listener) => {
                eprintln!("listening on {}", options.listen);
                cache_node::serve(listener, cache, options.max_clients).await;
                ExitCode::SUCCESS
            }
            Err(error) => {
                eprintln!("cannot listen on {}: {error}", options.listen);
                ExitCode::FAILURE
            }
        }
    })
}
