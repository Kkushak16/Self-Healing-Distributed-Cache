use cache_core::cache::{Cache, MIN_MEMORY};
use std::hash::{BuildHasher, RandomState};
use std::process::ExitCode;
use std::sync::Arc;
use tokio::net::TcpListener;

const USAGE: &str =
    "usage: cache-node [--listen 127.0.0.1:6379] [--memory-mb 256] [--max-clients 1024]

There is no authentication. Listen only on a private address.";

struct Options {
    listen: String,
    memory_mb: usize,
    max_clients: usize,
}

fn options(mut args: impl Iterator<Item = String>) -> Result<Options, String> {
    let mut options = Options {
        listen: "127.0.0.1:6379".into(),
        memory_mb: 256,
        max_clients: 1024,
    };
    while let Some(name) = args.next() {
        let value = args.next().ok_or(format!("{name} needs a value"))?;
        let number = || {
            value
                .parse()
                .map_err(|_| format!("{name} needs a whole number, not {value}"))
        };
        match name.as_str() {
            "--listen" => options.listen = value,
            "--memory-mb" => options.memory_mb = number()?,
            "--max-clients" => options.max_clients = number()?,
            _ => return Err(format!("unknown option {name}")),
        }
    }
    let min = MIN_MEMORY.div_ceil(1 << 20);
    if !(min..1 << 30).contains(&options.memory_mb) {
        return Err(format!("--memory-mb must be at least {min}"));
    }
    if !(1..=1 << 20).contains(&options.max_clients) {
        return Err("--max-clients must be between 1 and 1048576".into());
    }
    Ok(options)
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
    let cache = Arc::new(Cache::new(options.memory_mb << 20, seed));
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
