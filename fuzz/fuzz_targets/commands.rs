//! Feeds raw bytes to the parser and runs whatever parses.
#![no_main]

use cache_core::{cache::Cache, map::ShardMap, resp};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|input: &[u8]| {
    let map = ShardMap::new(vec!["127.0.0.1:1".parse().unwrap()]).unwrap();
    // Small enough that a few keys cause eviction.
    let cache = Cache::new(map, 0, 64 * 1200, 1);
    let mut rest = input;
    let mut out = Vec::new();
    let mut now = 0;
    while let Ok(Some(command)) = resp::parse(rest) {
        assert!((1..=rest.len()).contains(&command.used));
        assert_eq!(resp::parse(&rest[..command.used - 1]), Ok(None));
        out.clear();
        cache.execute(&command.args, now, &mut out);
        assert_eq!(out.is_empty(), command.args.is_empty());
        rest = &rest[command.used..];
        now += 1;
    }
    cache.check();
});
