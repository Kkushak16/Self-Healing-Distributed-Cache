use cache_core::cache::{Cache, FILL_LIMIT};
use cache_core::map::Nodes;
use cache_node::cluster;
use std::hash::{BuildHasher, RandomState};
use std::io;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use tokio::net::TcpListener;

const USAGE: &str = "usage: cache-node [options]
  --listen ADDRESS     where to accept clients (default 127.0.0.1:6379)
  --announce ADDRESS   the address others should use, if it differs from --listen
  --nodes LIST         all nodes of the cluster, 3 or more, separated by commas
                       (default: this node works alone)
                       Every node needs the same list in the same order.
  --data-dir PATH      where the first 3 nodes keep the state of the control group.
                       Needed with --nodes. Do not delete it while the cluster is in use.
  --memory-mb N        memory for stored data (default 256). Use the same on every node.
  --fill-limit N       most database loads that this node allows in any second to clients that
                       use FILL.GET (default 1000). The cluster allows the sum of all nodes.
  --max-clients N      most clients at once (default 1024)

Nodes talk to each other on their port plus 10000, over TCP and UDP.
There is no authentication. Listen only on a private address.";

struct Options {
    listen: String,
    nodes: Nodes,
    me: usize,
    data_dir: PathBuf,
    memory: usize,
    fill_limit: u32,
    max_clients: usize,
}

fn options(mut args: impl Iterator<Item = String>) -> Result<Options, String> {
    let mut listen = "127.0.0.1:6379".to_string();
    let (mut announce, mut nodes, mut data_dir) = (None, None, None);
    let (mut memory_mb, mut fill_limit, mut max_clients) = (256, FILL_LIMIT as usize, 1024);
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
            "--data-dir" => data_dir = Some(PathBuf::from(value)),
            "--memory-mb" => memory_mb = number()?,
            "--fill-limit" => fill_limit = number()?,
            "--max-clients" => max_clients = number()?,
            _ => return Err(format!("unknown option {name}")),
        }
    }

    let announce = announce.unwrap_or_else(|| listen.clone());
    if nodes.is_some() && data_dir.is_none() {
        return Err("--nodes needs --data-dir".into());
    }
    let nodes = nodes.unwrap_or_else(|| announce.clone());
    let nodes = Nodes::new(nodes.split(',').map(str::parse).collect::<Result<_, _>>()?)?;
    let me = nodes
        .position(&announce.parse()?)
        .ok_or(format!("this node, {announce}, is not in --nodes"))?;
    if nodes.count() > 1 {
        cluster::check(&nodes, &listen).map_err(|error| error.to_string())?;
    }
    let min = Cache::min_memory(nodes.count()).div_ceil(1 << 20);
    if !(min..1 << 30).contains(&memory_mb) {
        return Err(format!("--memory-mb must be at least {min}"));
    }
    // Each load needs a little memory for 10 seconds.
    if !(1..=10_000).contains(&fill_limit) {
        return Err("--fill-limit must be between 1 and 10000".into());
    }
    if !(1..=1 << 20).contains(&max_clients) {
        return Err("--max-clients must be between 1 and 1048576".into());
    }
    Ok(Options {
        listen,
        nodes,
        me,
        data_dir: data_dir.unwrap_or_default(),
        memory: memory_mb << 20,
        fill_limit: fill_limit as u32,
        max_clients,
    })
}

async fn run(options: Options) -> io::Result<()> {
    let random = || RandomState::new().hash_one(0);
    let listener = TcpListener::bind(&options.listen).await?;
    let (cache, replicators) = if options.nodes.count() == 1 {
        let node = options.nodes.get(0).clone();
        // Random, so that fill tokens of an earlier process on this address do not match.
        let cache = Cache::standalone(node, options.memory, random());
        let cache = cache.with_fill_limit(options.fill_limit);
        (Arc::new(cache), Arc::default())
    } else {
        // 0 means "no process" in the shard map.
        let run = random().max(1);
        let nodes = options.nodes;
        let cache = Cache::clustered(nodes.clone(), options.me, run, options.memory, random());
        let cache = Arc::new(cache.with_fill_limit(options.fill_limit));
        let (host, port) = cluster::check(&nodes, &options.listen)?;
        let address = (host.as_str(), port);
        let joined = Arc::clone(&cache);
        let directory = &options.data_dir;
        let replicators =
            cluster::join(joined, nodes, options.me, address, directory, random()).await?;
        (cache, replicators)
    };
    eprintln!("listening on {}", options.listen);
    cache_node::serve(listener, cache, replicators, options.max_clients).await;
    Ok(())
}

fn main() -> ExitCode {
    let options = match options(std::env::args().skip(1)) {
        Ok(options) => options,
        Err(message) => {
            eprintln!("{message}\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    let listen = options.listen.clone();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("the runtime starts");
    match runtime.block_on(run(options)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("cannot start on {listen}: {error}");
            ExitCode::FAILURE
        }
    }
}
