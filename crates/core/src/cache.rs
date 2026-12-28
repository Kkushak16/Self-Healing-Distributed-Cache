//! Runs client commands against the shards that one node serves.

use crate::map::{self, ShardMap};
use crate::resp;
use crate::slot::{SHARDS, shard_of, slot_of};
use crate::store::{NEVER, Shard, Stats, memory_for};
use std::sync::{Mutex, MutexGuard};

pub const MAX_KEY: usize = 1024;

/// Commands that name keys: name, number of arguments as Redis counts them, flag, position of the
/// last key. Cluster clients read this to learn which node to ask.
const KEY_COMMANDS: [(&str, i64, &str, i64); 8] = [
    ("get", 2, "readonly", 1),
    ("set", -3, "write", 1),
    ("del", -2, "write", -1),
    ("exists", -2, "readonly", -1),
    ("ttl", 2, "readonly", 1),
    ("pttl", 2, "readonly", 1),
    ("expire", 3, "write", 1),
    ("pexpire", 3, "write", 1),
];

const WRONG_ARGS: &str = "ERR wrong number of arguments";
const SYNTAX: &str = "ERR syntax error";
const NOT_INTEGER: &str = "ERR value is not an integer or out of range";
const BAD_EXPIRY: &str = "ERR invalid expire time";

pub struct Cache {
    map: ShardMap,
    me: usize,
    /// `None` for shards that another node serves.
    shards: Vec<Option<Mutex<Shard>>>,
    memory: usize,
}

enum Failure {
    Message(&'static str),
    Moved { slot: u16, owner: usize },
}

impl From<&'static str> for Failure {
    fn from(message: &'static str) -> Self {
        Self::Message(message)
    }
}

impl Cache {
    /// Creates node `me` of the cluster. Shards are the same size on every node with the same
    /// `memory`.
    pub fn new(map: ShardMap, me: usize, memory: usize, seed: u64) -> Self {
        let each = memory / map.most_shards();
        let shard = |shard| (map.owner(shard) == me).then(|| Mutex::new(Shard::new(each, seed)));
        Self {
            shards: (0..SHARDS).map(shard).collect(),
            map,
            me,
            memory,
        }
    }

    /// With less memory, the largest allowed value would not fit in a shard.
    pub fn min_memory(map: &ShardMap) -> usize {
        map.most_shards() * memory_for(MAX_KEY + resp::MAX_BULK)
    }

    /// Runs one command and appends exactly one reply to `out`. An empty command gets no reply.
    pub fn execute(&self, args: &[&[u8]], now: u64, out: &mut Vec<u8>) {
        let Some((name, args)) = args.split_first() else {
            return;
        };
        match self.run(name, args, now, out) {
            Ok(()) => {}
            Err(Failure::Message(message)) => resp::error(out, message),
            Err(Failure::Moved { slot, owner }) => self.map.write_moved(slot, owner, out),
        }
    }

    /// Must not write to `out` before returning an error.
    fn run(&self, name: &[u8], args: &[&[u8]], now: u64, out: &mut Vec<u8>) -> Result<(), Failure> {
        let mut upper = [0; 8];
        let Some(upper) = upper.get_mut(..name.len()) else {
            return Err("ERR unknown command".into());
        };
        upper.copy_from_slice(name);
        upper.make_ascii_uppercase();

        match (&*upper, args) {
            (b"GET", [key]) => match self.shard(&[key])?.get(key, now) {
                Some(value) => resp::bulk_pieces(out, value.len(), value),
                None => resp::nil(out),
            },
            (b"SET", [key, value, options @ ..]) => {
                let expires_at = set_options(options, now)?;
                self.shard(&[key])?
                    .set(key, value, expires_at, now)
                    .map_err(|_| "OOM value does not fit in the shard memory")?;
                resp::simple(out, "OK");
            }
            (b"DEL", keys @ [_, ..]) => {
                let mut shard = self.shard(keys)?;
                let deleted = keys.iter().filter(|key| shard.delete(key, now)).count();
                resp::integer(out, deleted as i64);
            }
            (b"EXISTS", keys @ [_, ..]) => {
                let mut shard = self.shard(keys)?;
                let found = keys
                    .iter()
                    .filter(|key| shard.expires_at(key, now).is_some())
                    .count();
                resp::integer(out, found as i64);
            }
            (b"TTL" | b"PTTL", [key]) => {
                let left = match self.shard(&[key])?.expires_at(key, now) {
                    None => -2,
                    Some(NEVER) => -1,
                    Some(at) if &*upper == b"PTTL" => (at - now) as i64,
                    Some(at) => ((at - now + 500) / 1000) as i64,
                };
                resp::integer(out, left);
            }
            (b"EXPIRE" | b"PEXPIRE", [key, amount]) => {
                let unit = if &*upper == b"EXPIRE" { 1000 } else { 1 };
                let expires_at = deadline(number(amount)?, unit, now)?;
                let existed = self.shard(&[key])?.set_expiry(key, expires_at, now);
                resp::integer(out, i64::from(existed));
            }
            (b"CLUSTER", [sub, key]) if sub.eq_ignore_ascii_case(b"KEYSLOT") => {
                resp::integer(out, i64::from(slot_of(key)));
            }
            (b"CLUSTER", [sub]) => match sub.to_ascii_uppercase().as_slice() {
                b"SLOTS" => self.map.write_slots(out),
                b"SHARDS" => self.map.write_shards(out),
                b"NODES" => resp::bulk(out, self.map.nodes_text(self.me).as_bytes()),
                b"INFO" => resp::bulk(out, self.map.info_text().as_bytes()),
                b"MYID" => resp::bulk(out, map::id(self.me).as_bytes()),
                _ => return Err("ERR unknown subcommand".into()),
            },
            (b"PING", []) => resp::simple(out, "PONG"),
            (b"PING", [message]) => resp::bulk(out, message),
            (b"HELLO", []) => hello(out),
            (b"HELLO", [version]) if *version == b"2" => hello(out),
            (b"HELLO", [_]) => return Err("NOPROTO unsupported protocol version".into()),
            (b"HELLO", _) => return Err(SYNTAX.into()),
            (b"CLIENT", [sub, _, _]) if sub.eq_ignore_ascii_case(b"SETINFO") => {
                resp::simple(out, "OK");
            }
            (b"CLIENT" | b"CLUSTER", [_, ..]) => {
                return Err("ERR unknown subcommand or wrong number of arguments".into());
            }
            (b"COMMAND", []) => {
                resp::array(out, KEY_COMMANDS.len());
                for (name, arity, flag, last_key) in KEY_COMMANDS {
                    resp::array(out, 6);
                    resp::bulk(out, name.as_bytes());
                    resp::integer(out, arity);
                    resp::array(out, 1);
                    resp::simple(out, flag);
                    for position in [1, last_key, 1] {
                        resp::integer(out, position);
                    }
                }
            }
            // Help texts for redis-cli, which accepts an empty list.
            (b"COMMAND", _) => resp::array(out, 0),
            (b"INFO", _) => resp::bulk(out, self.info().as_bytes()),
            (
                b"GET" | b"SET" | b"DEL" | b"EXISTS" | b"TTL" | b"PTTL" | b"EXPIRE" | b"PEXPIRE"
                | b"PING" | b"CLIENT" | b"CLUSTER",
                _,
            ) => return Err(WRONG_ARGS.into()),
            _ => return Err("ERR unknown command".into()),
        }
        Ok(())
    }

    /// Locks the shard that holds all of `keys`.
    fn shard(&self, keys: &[&[u8]]) -> Result<MutexGuard<'_, Shard>, Failure> {
        if keys.iter().any(|key| key.len() > MAX_KEY) {
            return Err("ERR key is longer than 1024 bytes".into());
        }
        let slot = slot_of(keys[0]);
        if keys[1..].iter().any(|key| slot_of(key) != slot) {
            return Err("CROSSSLOT Keys in request don't hash to the same slot".into());
        }
        let shard = shard_of(slot);
        match &self.shards[usize::from(shard)] {
            Some(shard) => Ok(lock(shard)),
            None => Err(Failure::Moved {
                slot,
                owner: self.map.owner(shard),
            }),
        }
    }

    fn info(&self) -> String {
        let (mut keys, mut used, mut total) = (0, 0, Stats::default());
        for shard in self.shards.iter().flatten() {
            let shard = lock(shard);
            let stats = shard.stats();
            keys += shard.len();
            used += shard.used();
            total.hits += stats.hits;
            total.misses += stats.misses;
            total.evictions += stats.evictions;
        }
        format!(
            "# Memory\r\nused_memory:{used}\r\nmaxmemory:{}\r\n\
             # Stats\r\nkeyspace_hits:{}\r\nkeyspace_misses:{}\r\nevicted_keys:{}\r\n\
             # Keyspace\r\nkeys:{keys}\r\n\
             # Cluster\r\ncluster_enabled:1\r\n",
            self.memory, total.hits, total.misses, total.evictions
        )
    }

    /// For tests and fuzzing.
    #[doc(hidden)]
    pub fn check(&self) {
        self.shards
            .iter()
            .flatten()
            .for_each(|shard| lock(shard).check());
    }
}

fn lock(shard: &Mutex<Shard>) -> MutexGuard<'_, Shard> {
    shard
        .lock()
        .expect("a panic while holding a shard stops the node")
}

fn hello(out: &mut Vec<u8>) {
    resp::array(out, 8);
    for (name, value) in [
        ("server", "self-healing-cache"),
        ("version", env!("CARGO_PKG_VERSION")),
    ] {
        resp::bulk(out, name.as_bytes());
        resp::bulk(out, value.as_bytes());
    }
    resp::bulk(out, b"proto");
    resp::integer(out, 2);
    resp::bulk(out, b"mode");
    resp::bulk(out, b"cluster");
}

fn number(text: &[u8]) -> Result<i64, &'static str> {
    std::str::from_utf8(text)
        .ok()
        .and_then(|text| text.parse().ok())
        .ok_or(NOT_INTEGER)
}

/// Turns an amount of time from `start` into an absolute time. A time in the past becomes 0.
fn deadline(amount: i64, unit: i64, start: u64) -> Result<u64, &'static str> {
    let at = amount
        .checked_mul(unit)
        .and_then(|ms| ms.checked_add(i64::try_from(start).ok()?))
        .ok_or(BAD_EXPIRY)?;
    Ok(u64::try_from(at).unwrap_or(0))
}

fn set_options(options: &[&[u8]], now: u64) -> Result<u64, &'static str> {
    let [option, amount] = options else {
        return if options.is_empty() {
            Ok(NEVER)
        } else {
            Err(SYNTAX)
        };
    };
    let (unit, start) = match option.to_ascii_uppercase().as_slice() {
        b"EX" => (1000, now),
        b"PX" => (1, now),
        b"EXAT" => (1000, 0),
        b"PXAT" => (1, 0),
        _ => return Err(SYNTAX),
    };
    match number(amount)? {
        ..=0 => Err(BAD_EXPIRY),
        amount => deadline(amount, unit, start),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Nodes of one cluster with the least memory allowed.
    fn cluster(count: usize) -> Vec<Cache> {
        let nodes = (0..count).map(|i| format!("10.0.0.1:{}", 7000 + i).parse().unwrap());
        let map = ShardMap::new(nodes.collect()).unwrap();
        let memory = Cache::min_memory(&map);
        (0..count)
            .map(|me| Cache::new(map.clone(), me, memory, 1))
            .collect()
    }

    /// Runs a space-separated command at time `now` and returns the raw reply.
    fn run(cache: &Cache, now: u64, command: &str) -> String {
        let args: Vec<&[u8]> = command.split(' ').map(str::as_bytes).collect();
        let mut out = Vec::new();
        cache.execute(&args, now, &mut out);
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn commands_reply_like_redis() {
        let cache = &cluster(1)[0];
        for (now, command, reply) in [
            (0, "PING", "+PONG\r\n"),
            (0, "ping hi", "$2\r\nhi\r\n"),
            (0, "GET a", "$-1\r\n"),
            (0, "SET a 1", "+OK\r\n"),
            (0, "get a", "$1\r\n1\r\n"),
            (0, "TTL a", ":-1\r\n"),
            (0, "TTL none", ":-2\r\n"),
            (0, "EXPIRE a 10", ":1\r\n"),
            (0, "EXPIRE none 10", ":0\r\n"),
            (4_000, "TTL a", ":6\r\n"),
            (4_000, "PTTL a", ":6000\r\n"),
            (9_999, "EXISTS a a", ":2\r\n"),
            (10_000, "EXISTS a", ":0\r\n"),
            (0, "SET b 1 PX 5", "+OK\r\n"),
            (4, "GET b", "$1\r\n1\r\n"),
            (5, "GET b", "$-1\r\n"),
            (5, "SET c 1 exat 1", "+OK\r\n"),
            (999, "PTTL c", ":1\r\n"),
            (2_000, "SET d 1", "+OK\r\n"),
            (2_000, "SET d 2 PXAT 1000", "+OK\r\n"),
            (2_000, "EXISTS d", ":0\r\n"),
            (0, "SET e 1 EX 10", "+OK\r\n"),
            (0, "SET e 2", "+OK\r\n"),
            (0, "TTL e", ":-1\r\n"),
            (0, "PEXPIRE e -1", ":1\r\n"),
            (0, "EXISTS e", ":0\r\n"),
            (0, "SET {t}1 x", "+OK\r\n"),
            (0, "SET {t}2 x", "+OK\r\n"),
            (0, "DEL {t}1 {t}2 {t}3", ":2\r\n"),
            (0, "CLUSTER KEYSLOT somekey", ":11058\r\n"),
            (0, "CLIENT SETINFO LIB-NAME x", "+OK\r\n"),
            (0, "COMMAND DOCS", "*0\r\n"),
            (
                0,
                "CLUSTER MYID",
                "$40\r\n0000000000000000000000000000000000000001\r\n",
            ),
        ] {
            assert_eq!(run(cache, now, command), reply, "{command} at {now}");
        }
        cache.check();
    }

    #[test]
    fn bad_commands_get_one_error() {
        let cache = &cluster(1)[0];
        let long_key = format!("GET {}", "k".repeat(MAX_KEY + 1));
        for (command, start) in [
            ("GET", "-ERR wrong number"),
            ("GET a b", "-ERR wrong number"),
            ("NOPE", "-ERR unknown command"),
            ("AVERYLONGCOMMAND", "-ERR unknown command"),
            ("SET a 1 EX", "-ERR syntax"),
            ("SET a 1 NX 5", "-ERR syntax"),
            ("SET a 1 EX 0", "-ERR invalid expire"),
            ("SET a 1 EX x", "-ERR value is not an integer"),
            ("SET a 1 EX 9223372036854775807", "-ERR invalid expire"),
            ("EXPIRE a 9223372036854775807", "-ERR invalid expire"),
            ("DEL a b", "-CROSSSLOT"),
            ("HELLO 3", "-NOPROTO"),
            ("CLUSTER RESET", "-ERR unknown subcommand"),
            (&long_key, "-ERR key is longer"),
        ] {
            let reply = run(cache, 0, command);
            assert!(reply.starts_with(start), "{command}: {reply}");
            assert_eq!(reply.matches("\r\n").count(), 1, "{command}: {reply}");
        }
    }

    #[test]
    fn exactly_one_node_serves_a_key_and_the_others_point_to_it() {
        let nodes = cluster(3);
        let mut served = [0; 3];
        for n in 0..300 {
            let replies: Vec<_> = nodes
                .iter()
                .map(|node| run(node, 0, &format!("SET key:{n} x")))
                .collect();
            let owner = replies.iter().position(|reply| reply == "+OK\r\n").unwrap();
            let slot = slot_of(format!("key:{n}").as_bytes());
            let moved = format!("-MOVED {slot} 10.0.0.1:{}\r\n", 7000 + owner);
            for (node, reply) in replies.iter().enumerate() {
                assert!(node == owner || *reply == moved, "{reply}");
            }
            served[owner] += 1;
        }
        assert!(served.iter().all(|&count| count > 70), "{served:?}");
    }

    #[test]
    fn cluster_replies_match_the_redis_format() {
        let node = &cluster(2)[1];
        let (a, b) = (map::id(0), map::id(1));
        assert_eq!(
            run(node, 0, "CLUSTER SLOTS"),
            format!(
                "*2\r\n*3\r\n:0\r\n:8191\r\n*4\r\n$8\r\n10.0.0.1\r\n:7000\r\n$40\r\n{a}\r\n*0\r\n\
                 *3\r\n:8192\r\n:16383\r\n*4\r\n$8\r\n10.0.0.1\r\n:7001\r\n$40\r\n{b}\r\n*0\r\n"
            )
        );
        assert_eq!(
            node.map.nodes_text(1),
            format!(
                "{a} 10.0.0.1:7000@0 master - 0 0 0 connected 0-8191\n\
                 {b} 10.0.0.1:7001@0 myself,master - 0 0 0 connected 8192-16383\n"
            )
        );
    }

    #[test]
    fn the_largest_value_fits_at_the_minimum_memory() {
        let cache = &cluster(1)[0];
        let (key, value) = (vec![b'k'; MAX_KEY], vec![b'v'; resp::MAX_BULK]);
        let mut out = Vec::new();
        cache.execute(&[b"SET", &key, &value], 0, &mut out);
        assert_eq!(out, b"+OK\r\n");
    }
}
