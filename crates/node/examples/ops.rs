//! Time per command without the network. Run: cargo run --release -p cache-node --example ops

use cache_core::cache::{Cache, Session};
use cache_core::resp;
use std::hint::black_box;
use std::time::{Duration, Instant};

const KEYS: usize = 100_000;

fn command(input: &mut Vec<u8>, args: &[&[u8]]) {
    resp::array(input, args.len());
    args.iter().for_each(|arg| resp::bulk(input, arg));
}

/// Scatters keys so that neighbours in the input are not neighbours in memory.
fn key(n: usize) -> Vec<u8> {
    format!("key:{:012}", n * 7919 % KEYS).into_bytes()
}

fn run(input: &[u8], mut each: impl FnMut(&[&[u8]])) -> usize {
    let (mut at, mut count) = (0, 0);
    while let Some(parsed) = resp::parse(&input[at..]).unwrap() {
        each(&parsed.args);
        at += parsed.used;
        count += 1;
    }
    count
}

/// Prints the best of several passes, which is the least disturbed by other programs.
fn measure(name: &str, input: &[u8], mut each: impl FnMut(&[&[u8]])) {
    let end = Instant::now() + Duration::from_secs(1);
    let mut best = f64::MAX;
    while Instant::now() < end {
        let start = Instant::now();
        let count = run(black_box(input), &mut each);
        best = best.min(start.elapsed().as_nanos() as f64 / count as f64);
    }
    println!("{name:<34} {best:>10.0} ns");
}

fn cache(memory: usize) -> Cache {
    Cache::standalone("127.0.0.1:1".parse().unwrap(), memory, 1)
}

fn main() {
    let value = [b'x'; 100];
    let (mut gets, mut sets) = (Vec::new(), Vec::new());
    for n in 0..KEYS {
        command(&mut gets, &[b"GET", &key(n)]);
        command(&mut sets, &[b"SET", &key(n), &value]);
    }
    let mut out = Vec::new();

    measure("parse GET only", &gets, |args| {
        black_box(args);
    });
    let cache = cache(256 << 20);
    let now = cache.begin(0, 0);
    let mut session = Session::default();
    let mut execute = |args: &[&[u8]]| {
        out.clear();
        cache.execute_in(&mut session, args, &now, &mut out);
        black_box(&out);
    };
    measure("GET, missing", &gets, &mut execute);
    measure("SET, 100 bytes, overwrite", &sets, &mut execute);
    measure("GET, 100 bytes, found", &gets, &mut execute);

    let mut scan = Vec::new();
    let mut n = 0u64;
    let small = self::cache(80 << 20);
    let mut writer = Session::default();
    measure("SET, 100 bytes, new key, evicts", &sets, |args| {
        n += 1;
        scan.clear();
        let args = [args[0], &n.to_be_bytes(), args[2]];
        small.execute_in(&mut writer, &args, &now, &mut scan);
    });

    let large = vec![b'x'; 1 << 20];
    for (name, first) in [("SET, 1 MiB", &b"SET"[..]), ("GET, 1 MiB", b"GET")] {
        let mut input = Vec::new();
        for n in 0..20 {
            match first {
                b"SET" => command(&mut input, &[first, &key(n), &large]),
                _ => command(&mut input, &[first, &key(n)]),
            }
        }
        measure(name, &input, &mut execute);
    }
}
