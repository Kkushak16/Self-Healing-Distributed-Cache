//! One shard: a map with expiry and a fixed amount of memory.
//!
//! **Memory.** Data lives in a pool of 128-byte slots. An entry takes one slot, plus more slots
//! linked behind it if it is long. Nothing else grows, so memory use has a hard limit and cannot
//! fragment, whatever mix of sizes is stored.
//!
//! **Eviction** is S3-FIFO. New keys enter a small queue, about 10% of the memory. Keys used again
//! while there move to the main queue; the rest leave quickly, so a scan of one-time keys cannot
//! push out popular ones. A "ghost" table remembers hashes of keys that left the small queue, and
//! a key that returns while remembered goes straight to the main queue.
//!
//! **Journal.** A primary records every change, including evictions and removed expired keys. A
//! replica of the same size that replays them holds the same entries, so it never needs to evict.

use crate::resp;
use std::collections::BTreeMap;
use std::hash::{DefaultHasher, Hasher};

pub const NEVER: u64 = u64::MAX;
const NIL: u32 = u32::MAX;
const MAX_USES: u8 = 3;

const BODY: usize = 124;
const HEADER: usize = 32;
/// A slot, its bucket and its ghost.
const SLOT_MEMORY: usize = size_of::<Slot>() + size_of::<u32>() + size_of::<Ghost>();

/// The memory a shard needs to hold one entry with this many bytes of key and value.
pub const fn memory_for(bytes: usize) -> usize {
    slots_for(bytes) * SLOT_MEMORY
}

const fn slots_for(bytes: usize) -> usize {
    (HEADER + bytes).div_ceil(BODY)
}

struct Slot {
    /// The next slot of the same entry, or the next free slot.
    link: u32,
    /// The first slot of an entry starts with its header. Key and value follow without a gap.
    body: [u8; BODY],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Queue {
    Small,
    Main,
}

/// The decoded header of an entry.
#[derive(Clone, Copy)]
struct Entry {
    /// Neighbour towards the head (newer).
    prev: u32,
    /// Neighbour towards the tail (older).
    next: u32,
    /// The next entry in the same bucket.
    chain: u32,
    hash: u32,
    value_len: u32,
    expires_at: u64,
    key_len: u16,
    uses: u8,
    queue: Queue,
}

impl Entry {
    fn decode(body: &[u8; BODY]) -> Self {
        let word =
            |at: usize| u32::from_le_bytes([body[at], body[at + 1], body[at + 2], body[at + 3]]);
        Self {
            prev: word(0),
            next: word(4),
            chain: word(8),
            hash: word(12),
            value_len: word(16),
            expires_at: u64::from(word(20)) | u64::from(word(24)) << 32,
            key_len: u16::from_le_bytes([body[28], body[29]]),
            uses: body[30],
            queue: if body[31] == 0 {
                Queue::Small
            } else {
                Queue::Main
            },
        }
    }

    fn encode(&self, body: &mut [u8; BODY]) {
        body[0..4].copy_from_slice(&self.prev.to_le_bytes());
        body[4..8].copy_from_slice(&self.next.to_le_bytes());
        body[8..12].copy_from_slice(&self.chain.to_le_bytes());
        body[12..16].copy_from_slice(&self.hash.to_le_bytes());
        body[16..20].copy_from_slice(&self.value_len.to_le_bytes());
        body[20..28].copy_from_slice(&self.expires_at.to_le_bytes());
        body[28..30].copy_from_slice(&self.key_len.to_le_bytes());
        body[30] = self.uses;
        body[31] = self.queue as u8;
    }

    fn slots(&self) -> usize {
        slots_for(usize::from(self.key_len) + self.value_len as usize)
    }
}

/// Remembers one evicted key. A newer one with the same position replaces it.
#[derive(Clone, Copy, Default)]
struct Ghost {
    hash: u32,
    /// The value of `ghost_clock` when the key was evicted.
    time: u32,
}

struct List {
    head: u32,
    tail: u32,
    len: usize,
    slots: usize,
}

impl List {
    const EMPTY: Self = Self {
        head: NIL,
        tail: NIL,
        len: 0,
        slots: 0,
    };
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Stats {
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
}

#[derive(Debug, PartialEq, Eq)]
pub struct TooLarge;

/// A run of bytes that may span several slots, read as one piece per slot.
#[derive(Clone)]
pub struct Pieces<'a> {
    slots: &'a [Slot],
    at: u32,
    offset: usize,
    left: usize,
}

impl Pieces<'_> {
    pub fn len(&self) -> usize {
        self.left
    }

    pub fn is_empty(&self) -> bool {
        self.left == 0
    }
}

impl<'a> Iterator for Pieces<'a> {
    type Item = &'a [u8];

    fn next(&mut self) -> Option<&'a [u8]> {
        if self.left == 0 {
            return None;
        }
        let mut slot = &self.slots[self.at as usize];
        while self.offset >= BODY {
            self.offset -= BODY;
            self.at = slot.link;
            slot = &self.slots[self.at as usize];
        }
        let end = BODY.min(self.offset + self.left);
        let piece = &slot.body[self.offset..end];
        self.left -= piece.len();
        self.offset = BODY;
        Some(piece)
    }
}

/// Permission for one client to load a missing key from the database.
struct Fill {
    token: u64,
    /// On a clock that never jumps, unlike the other times here.
    until: u64,
}

/// Times are milliseconds since the Unix epoch and always come from the caller.
pub struct Shard {
    /// Never grows past its first capacity.
    slots: Vec<Slot>,
    free: u32,
    /// The first entry of each hash bucket.
    buckets: Vec<u32>,
    ghosts: Vec<Ghost>,
    ghost_clock: u32,
    small: List,
    main: List,
    seed: u64,
    stats: Stats,
    /// Changes since the caller last took them, or `None` if nobody needs them.
    pub journal: Option<Vec<Change>>,
    /// By the hash of the key. Two keys with the same hash share a fill, so one of them waits
    /// longer than it must.
    fills: BTreeMap<u32, Fill>,
    /// Expired fills are removed when there are this many.
    fills_sweep: usize,
}

/// One change to a shard, written like a client command.
pub type Change = Box<[u8]>;

fn encode(parts: &[&[u8]]) -> Change {
    let mut op = Vec::with_capacity(32 + parts.iter().map(|p| p.len() + 16).sum::<usize>());
    resp::array(&mut op, parts.len());
    parts.iter().for_each(|part| resp::bulk(&mut op, part));
    op.into()
}

impl Shard {
    /// `seed` should be secret and random in production, so clients cannot choose colliding keys.
    pub fn new(memory: usize, seed: u64) -> Self {
        let count = (memory / SLOT_MEMORY).clamp(1, NIL as usize);
        Self {
            slots: Vec::with_capacity(count),
            free: NIL,
            buckets: vec![NIL; count],
            ghosts: vec![Ghost::default(); count],
            ghost_clock: 0,
            small: List::EMPTY,
            main: List::EMPTY,
            seed,
            stats: Stats::default(),
            journal: None,
            fills: BTreeMap::new(),
            fills_sweep: 0,
        }
    }

    pub fn len(&self) -> usize {
        self.small.len + self.main.len
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Bytes of memory in use, including overhead.
    pub fn used(&self) -> usize {
        self.used_slots() * SLOT_MEMORY
    }

    fn used_slots(&self) -> usize {
        self.small.slots + self.main.slots
    }

    fn total_slots(&self) -> usize {
        self.buckets.len()
    }

    pub fn stats(&self) -> Stats {
        self.stats
    }

    /// Reads a value for a client, which counts towards keeping the key.
    pub fn get(&mut self, key: &[u8], now: u64) -> Option<Pieces<'_>> {
        let Some((at, mut entry)) = self.live(key, now) else {
            self.stats.misses += 1;
            return None;
        };
        self.stats.hits += 1;
        if entry.uses < MAX_USES {
            entry.uses += 1;
            self.store(at, &entry);
        }
        Some(self.value(at, &entry))
    }

    fn key(&self, at: u32, entry: &Entry) -> Pieces<'_> {
        Pieces {
            slots: &self.slots,
            at,
            offset: HEADER,
            left: usize::from(entry.key_len),
        }
    }

    fn value(&self, at: u32, entry: &Entry) -> Pieces<'_> {
        Pieces {
            slots: &self.slots,
            at,
            offset: HEADER + usize::from(entry.key_len),
            left: entry.value_len as usize,
        }
    }

    /// Returns the expiry time, or `NEVER`, without counting as a use.
    pub fn expires_at(&mut self, key: &[u8], now: u64) -> Option<u64> {
        self.live(key, now).map(|(_, entry)| entry.expires_at)
    }

    /// Returns whether the key existed.
    pub fn set_expiry(&mut self, key: &[u8], expires_at: u64, now: u64) -> bool {
        let Some((at, mut entry)) = self.live(key, now) else {
            return false;
        };
        if expires_at <= now {
            self.remove(at);
            self.record(&[b"D", key]);
        } else {
            entry.expires_at = expires_at;
            self.store(at, &entry);
            self.record(&[b"E", key, &expires_at.to_le_bytes()]);
        }
        true
    }

    /// Whether a client is loading this key.
    pub fn is_filling(&self, key: &[u8], mono: u64) -> bool {
        let fill = self.fills.get(&self.hash(key));
        fill.is_some_and(|fill| mono < fill.until)
    }

    /// Allows the owner of `token` to store this key, until it is written or deleted.
    pub fn start_fill(&mut self, key: &[u8], token: u64, mono: u64, until: u64) {
        if self.fills.len() >= self.fills_sweep {
            self.fills.retain(|_, fill| mono < fill.until);
            self.fills_sweep = 2 * self.fills.len().max(16);
        }
        self.fills.insert(self.hash(key), Fill { token, until });
    }

    /// Whether `token` may still store this key.
    pub fn may_fill(&self, key: &[u8], token: u64, mono: u64) -> bool {
        let fill = self.fills.get(&self.hash(key));
        fill.is_some_and(|fill| fill.token == token && mono < fill.until)
    }

    /// Forgets all fills. Needed when another node may have changed the shard.
    pub fn cancel_fills(&mut self) {
        self.fills.clear();
    }

    /// Returns whether the key existed.
    pub fn delete(&mut self, key: &[u8], now: u64) -> bool {
        // Also if the key is missing: the client says that what a loader has read is outdated.
        if !self.fills.is_empty() {
            self.fills.remove(&self.hash(key));
        }
        let Some((at, _)) = self.live(key, now) else {
            return false;
        };
        self.remove(at);
        self.record(&[b"D", key]);
        true
    }

    /// On `TooLarge` the old value, if any, stays.
    pub fn set(
        &mut self,
        key: &[u8],
        value: &[u8],
        expires_at: u64,
        now: u64,
    ) -> Result<(), TooLarge> {
        let key_len = u16::try_from(key.len()).map_err(|_| TooLarge)?;
        let value_len = u32::try_from(value.len()).map_err(|_| TooLarge)?;
        let needed = slots_for(key.len() + value.len());
        if needed > self.total_slots() {
            return Err(TooLarge);
        }
        let hash = self.hash(key);
        self.fills.remove(&hash);
        let (queue, uses) = match self.find(key, hash) {
            Some((at, old)) => {
                self.remove(at);
                (old.queue, (old.uses + 1).min(MAX_USES))
            }
            None if self.is_ghost(hash) => (Queue::Main, 0),
            None => (Queue::Small, 0),
        };
        if expires_at <= now {
            self.record(&[b"D", key]);
            return Ok(());
        }
        while self.used_slots() + needed > self.total_slots() {
            self.evict_step(now);
        }

        let bucket = self.position(hash);
        let entry = Entry {
            prev: NIL,
            next: NIL,
            chain: self.buckets[bucket],
            hash,
            value_len,
            expires_at,
            key_len,
            uses,
            queue,
        };
        let at = self.write(&entry, key, value);
        self.buckets[bucket] = at;
        self.push(at, queue);
        self.record(&[b"S", key, value, &expires_at.to_le_bytes()]);
        Ok(())
    }

    fn record(&mut self, parts: &[&[u8]]) {
        if let Some(journal) = &mut self.journal {
            journal.push(encode(parts));
        }
    }

    /// Applies one change from the primary's journal, as read by `resp::parse`. Expired entries
    /// stay until the primary removes them, so that both copies use the same memory.
    pub fn replay(&mut self, op: &[&[u8]]) {
        let time = |bytes: &[u8]| bytes.try_into().map(u64::from_le_bytes);
        match op {
            [b"S", key, value, at] => {
                if let Ok(at) = time(at) {
                    // Too large only if the nodes were given different amounts of memory.
                    let _ = self.set(key, value, at, 0);
                }
            }
            [b"C", key, value, at, [heat]] => {
                if let Ok(at) = time(at)
                    && self.set(key, value, at, 0).is_ok()
                    && let Some((at, _)) = self.find(key, self.hash(key))
                {
                    self.unlink(at);
                    self.update(at, |entry| entry.uses = heat & MAX_USES);
                    self.push(
                        at,
                        if *heat > MAX_USES {
                            Queue::Main
                        } else {
                            Queue::Small
                        },
                    );
                }
            }
            [b"E", key, at] => {
                if let Ok(at) = time(at) {
                    self.set_expiry(key, at, 0);
                }
            }
            [b"D", key] => {
                self.delete(key, 0);
            }
            _ => {}
        }
    }

    /// Writes the entries of the next hash buckets as changes, until they have about `size` bytes.
    /// `bucket` is where to go on, or `None` after the last one. An entry never changes its bucket,
    /// so none is missed if the shard changes between two calls.
    pub fn export(&self, bucket: &mut Option<usize>, size: usize) -> Vec<Change> {
        let (mut changes, mut bytes) = (Vec::new(), 0);
        while let Some(current) = *bucket
            && bytes < size
        {
            let mut at = self.buckets[current];
            while at != NIL {
                let entry = self.load(at);
                let key = self.key(at, &entry).collect::<Vec<_>>().concat();
                let value = self.value(at, &entry).collect::<Vec<_>>().concat();
                // How useful the entry is, so that a promoted copy evicts the right ones.
                let heat = entry.uses
                    + if entry.queue == Queue::Main {
                        MAX_USES + 1
                    } else {
                        0
                    };
                let expiry = entry.expires_at.to_le_bytes();
                let change = encode(&[b"C", &key, &value, &expiry, &[heat]]);
                bytes += change.len();
                changes.push(change);
                at = entry.chain;
            }
            *bucket = Some(current + 1).filter(|&next| next < self.buckets.len());
        }
        changes
    }

    /// Equal for two shards that hold the same keys, values and expiry times.
    pub fn checksum(&self) -> u64 {
        let changes = self.export(&mut Some(0), usize::MAX);
        let hash = |change: Change| {
            let mut hasher = DefaultHasher::new();
            // Without the last part, which says how useful the entry is.
            hasher.write(&change[..change.len() - 3]);
            hasher.finish()
        };
        changes.into_iter().map(hash).fold(0, u64::wrapping_add)
    }

    /// For tests: how many fills are remembered.
    #[doc(hidden)]
    pub fn fills(&self) -> usize {
        self.fills.len()
    }

    /// Reads a value without counting as a use.
    pub fn peek(&self, key: &[u8]) -> Option<Vec<u8>> {
        let (at, entry) = self.find(key, self.hash(key))?;
        Some(self.value(at, &entry).collect::<Vec<_>>().concat())
    }

    /// Fills free slots with an entry. The caller has made sure that there are enough.
    fn write(&mut self, entry: &Entry, key: &[u8], value: &[u8]) -> u32 {
        let first = self.take_slot();
        entry.encode(&mut self.slots[first as usize].body);
        let mut data = [key, value];
        let (mut at, mut offset) = (first, HEADER);
        loop {
            let mut room = &mut self.slots[at as usize].body[offset..];
            for part in &mut data {
                let len = room.len().min(part.len());
                let (fits, rest) = part.split_at(len);
                room[..len].copy_from_slice(fits);
                room = &mut room[len..];
                *part = rest;
            }
            if data[1].is_empty() && data[0].is_empty() {
                return first;
            }
            let next = self.take_slot();
            self.slots[at as usize].link = next;
            (at, offset) = (next, 0);
        }
    }

    fn take_slot(&mut self) -> u32 {
        if self.free == NIL {
            debug_assert!(self.slots.len() < self.total_slots());
            self.slots.push(Slot {
                link: NIL,
                body: [0; BODY],
            });
            return (self.slots.len() - 1) as u32;
        }
        let at = self.free;
        self.free = std::mem::replace(&mut self.slots[at as usize].link, NIL);
        at
    }

    fn load(&self, at: u32) -> Entry {
        Entry::decode(&self.slots[at as usize].body)
    }

    fn store(&mut self, at: u32, entry: &Entry) {
        entry.encode(&mut self.slots[at as usize].body);
    }

    fn update(&mut self, at: u32, change: impl FnOnce(&mut Entry)) {
        let mut entry = self.load(at);
        change(&mut entry);
        self.store(at, &entry);
    }

    fn hash(&self, key: &[u8]) -> u32 {
        let mut hasher = DefaultHasher::new();
        hasher.write_u64(self.seed);
        hasher.write(key);
        hasher.finish() as u32
    }

    /// Spreads hashes evenly over the buckets and ghosts.
    fn position(&self, hash: u32) -> usize {
        ((u64::from(hash) * self.total_slots() as u64) >> 32) as usize
    }

    fn find(&self, key: &[u8], hash: u32) -> Option<(u32, Entry)> {
        let mut at = self.buckets[self.position(hash)];
        while at != NIL {
            let entry = self.load(at);
            if entry.hash == hash && self.has_key(at, &entry, key) {
                return Some((at, entry));
            }
            at = entry.chain;
        }
        None
    }

    fn has_key(&self, at: u32, entry: &Entry, key: &[u8]) -> bool {
        let mut rest = key;
        let mut stored = self.key(at, entry);
        stored.len() == key.len()
            && stored.all(|piece| {
                let (start, after) = rest.split_at(piece.len());
                rest = after;
                start == piece
            })
    }

    /// Finds a key that has not expired.
    // shortcut: an expired key that nobody reads keeps its memory until it reaches a queue tail; add
    // a background sweep if expired data is seen to lower the hit rate.
    fn live(&mut self, key: &[u8], now: u64) -> Option<(u32, Entry)> {
        let found = self.find(key, self.hash(key))?;
        if found.1.expires_at <= now {
            self.remove(found.0);
            self.record(&[b"D", key]);
            return None;
        }
        Some(found)
    }

    /// Frees one entry, or moves one closer to being freed. Calling it repeatedly always frees
    /// memory, because each move uses up some of an entry's use count.
    fn evict_step(&mut self, now: u64) {
        let small_is_full = self.small.slots * 10 >= self.total_slots();
        let from_small = self.small.len > 0 && (small_is_full || self.main.len == 0);
        let at = if from_small {
            self.small.tail
        } else {
            self.main.tail
        };
        let entry = self.load(at);
        if entry.expires_at <= now {
            self.discard(at, &entry);
        } else if from_small && entry.uses > 1 {
            self.move_to_main(at, 0);
        } else if !from_small && entry.uses > 0 {
            self.move_to_main(at, entry.uses - 1);
        } else {
            if from_small {
                let position = self.position(entry.hash);
                self.ghost_clock = self.ghost_clock.wrapping_add(1);
                self.ghosts[position] = Ghost {
                    hash: entry.hash,
                    time: self.ghost_clock,
                };
            }
            self.discard(at, &entry);
            self.stats.evictions += 1;
        }
    }

    fn discard(&mut self, at: u32, entry: &Entry) {
        if self.journal.is_some() {
            let key = self.key(at, entry).collect::<Vec<_>>().concat();
            self.record(&[b"D", &key]);
        }
        self.remove(at);
    }

    fn move_to_main(&mut self, at: u32, uses: u8) {
        self.unlink(at);
        self.update(at, |entry| entry.uses = uses);
        self.push(at, Queue::Main);
    }

    /// Whether the key was evicted recently: within as many evictions as there are entries.
    fn is_ghost(&self, hash: u32) -> bool {
        let ghost = self.ghosts[self.position(hash)];
        let age = self.ghost_clock.wrapping_sub(ghost.time) as usize;
        ghost.hash == hash && ghost.time != 0 && age < self.len()
    }

    fn remove(&mut self, at: u32) {
        let entry = self.unlink(at);
        let bucket = self.position(entry.hash);
        if self.buckets[bucket] == at {
            self.buckets[bucket] = entry.chain;
        } else {
            let mut before = self.buckets[bucket];
            loop {
                let next = self.load(before).chain;
                if next == at {
                    break;
                }
                before = next;
            }
            self.update(before, |before| before.chain = entry.chain);
        }
        let mut last = at;
        while self.slots[last as usize].link != NIL {
            last = self.slots[last as usize].link;
        }
        self.slots[last as usize].link = self.free;
        self.free = at;
    }

    fn list(&mut self, queue: Queue) -> &mut List {
        match queue {
            Queue::Small => &mut self.small,
            Queue::Main => &mut self.main,
        }
    }

    /// Puts an entry at the head of a queue.
    fn push(&mut self, at: u32, queue: Queue) {
        let mut entry = self.load(at);
        let list = self.list(queue);
        entry.prev = NIL;
        entry.next = list.head;
        entry.queue = queue;
        list.head = at;
        list.len += 1;
        list.slots += entry.slots();
        if entry.next == NIL {
            list.tail = at;
        } else {
            self.update(entry.next, |older| older.prev = at);
        }
        self.store(at, &entry);
    }

    /// Takes an entry out of its queue and returns it.
    fn unlink(&mut self, at: u32) -> Entry {
        let entry = self.load(at);
        let list = self.list(entry.queue);
        list.len -= 1;
        list.slots -= entry.slots();
        if entry.prev == NIL {
            list.head = entry.next;
        }
        if entry.next == NIL {
            list.tail = entry.prev;
        }
        if entry.prev != NIL {
            self.update(entry.prev, |newer| newer.next = entry.next);
        }
        if entry.next != NIL {
            self.update(entry.next, |older| older.prev = entry.prev);
        }
        entry
    }

    /// Walks every structure and panics if they disagree. For tests and fuzzing.
    #[doc(hidden)]
    pub fn check(&self) {
        let count_links = |mut at: u32| {
            let mut count = 0;
            while at != NIL {
                count += 1;
                at = self.slots[at as usize].link;
            }
            count
        };
        let mut used = 0;
        for (list, queue) in [(&self.small, Queue::Small), (&self.main, Queue::Main)] {
            let (mut at, mut prev, mut len, mut slots) = (list.head, NIL, 0, 0);
            while at != NIL {
                let entry = self.load(at);
                assert_eq!((entry.queue, entry.prev), (queue, prev));
                assert_eq!(count_links(at), entry.slots());
                len += 1;
                slots += entry.slots();
                (prev, at) = (at, entry.next);
            }
            assert_eq!((list.tail, list.len, list.slots), (prev, len, slots));
            used += slots;
        }
        assert_eq!(
            used + count_links(self.free),
            self.slots.len(),
            "lost slots"
        );
        assert!(self.slots.len() <= self.total_slots(), "over the limit");
        let mut indexed = 0;
        for (bucket, &first) in self.buckets.iter().enumerate() {
            let mut at = first;
            while at != NIL {
                let entry = self.load(at);
                assert_eq!(self.position(entry.hash), bucket);
                indexed += 1;
                at = entry.chain;
            }
        }
        assert_eq!(indexed, self.len(), "index and queues differ");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use std::collections::BTreeMap;

    #[test]
    fn a_scan_of_one_time_keys_does_not_evict_popular_keys() {
        let mut shard = Shard::new(1000 * memory_for(18), 1);
        let key = |n: u64| n.to_be_bytes();
        for popular in 0..500 {
            shard.set(&key(popular), &[0; 10], NEVER, 0).unwrap();
            shard.get(&key(popular), 0);
            shard.get(&key(popular), 0);
        }
        for once in 1_000_000..1_010_000 {
            shard.set(&key(once), &[0; 10], NEVER, 0).unwrap();
        }
        shard.check();
        let kept = (0..500)
            .filter(|&k| shard.get(&key(k), 0).is_some())
            .count();
        assert_eq!(kept, 500);
        assert!(shard.stats().evictions > 9_000);
    }

    #[test]
    fn a_key_that_returns_soon_after_eviction_goes_to_the_main_queue() {
        let mut shard = Shard::new(20 * memory_for(1), 1);
        for key in 0..=20u8 {
            shard.set(&[key], b"", NEVER, 0).unwrap();
        }
        assert_eq!(shard.expires_at(&[0], 0), None, "the oldest was evicted");
        shard.set(&[0], b"", NEVER, 0).unwrap();
        assert_eq!(shard.main.len, 1);
        shard.check();
    }

    #[test]
    fn a_value_over_the_budget_is_refused_and_the_old_one_stays() {
        let mut shard = Shard::new(memory_for(50), 1);
        shard.set(b"k", b"old", NEVER, 0).unwrap();
        assert_eq!(shard.set(b"k", &[0; 100], NEVER, 0), Err(TooLarge));
        assert_eq!(shard.get(b"k", 0).unwrap().next(), Some(&b"old"[..]));
    }

    #[test]
    fn keys_and_values_of_any_length_survive_slot_boundaries() {
        for key_len in [0, 1, 91, 92, 93, 216, 217, 1024] {
            for value_len in [0, 1, 91, 92, 93, 123, 124, 125, 5000] {
                let mut shard = Shard::new(1 << 20, 1);
                let key: Vec<u8> = (0..key_len).map(|i| i as u8).collect();
                let value: Vec<u8> = (0..value_len).map(|i| (i * 7) as u8).collect();
                shard.set(&key, &value, NEVER, 0).unwrap();
                shard.check();
                let found = shard.get(&key, 0).unwrap();
                assert_eq!(found.len(), value_len);
                assert_eq!(found.collect::<Vec<_>>().concat(), value);
                let mut other = key.clone();
                if let Some(last) = other.last_mut() {
                    *last ^= 1;
                    assert!(shard.get(&other, 0).is_none());
                }
            }
        }
    }

    #[derive(Debug, Clone)]
    enum Op {
        Get(u8),
        Set(u8, usize, Option<u64>),
        Delete(u8),
        Expire(u8, u64),
        Wait(u64),
    }

    fn op() -> impl Strategy<Value = Op> {
        let key = 0..40u8;
        prop_oneof![
            4 => key.clone().prop_map(Op::Get),
            4 => (key.clone(), 0..300usize, prop::option::of(0..50u64))
                .prop_map(|(k, len, ttl)| Op::Set(k, len, ttl)),
            1 => key.clone().prop_map(Op::Delete),
            1 => (key, 0..50u64).prop_map(|(k, ttl)| Op::Expire(k, ttl)),
            1 => (0..20u64).prop_map(Op::Wait),
        ]
    }

    /// Runs the same operations on the shard and on a plain map. A key may be missing from the
    /// shard only if eviction is possible, and a value that is present must be the latest one.
    fn compare_with_model(ops: Vec<Op>, budget: usize, may_evict: bool) {
        let mut shard = Shard::new(budget, 7);
        let mut model: BTreeMap<u8, (Vec<u8>, u64)> = BTreeMap::new();
        let mut now = 1000;
        for (step, op) in ops.into_iter().enumerate() {
            model.retain(|_, (_, expires_at)| *expires_at > now);
            match op {
                Op::Get(k) => {
                    let found = shard
                        .get(&[k], now)
                        .map(|value| value.collect::<Vec<_>>().concat());
                    if found.is_some() || !may_evict {
                        assert_eq!(found.as_ref(), model.get(&k).map(|(v, _)| v));
                    }
                }
                Op::Set(k, len, ttl) => {
                    let value = vec![step as u8; len];
                    let expires_at = ttl.map_or(NEVER, |ttl| now + ttl);
                    shard.set(&[k], &value, expires_at, now).unwrap();
                    model.insert(k, (value, expires_at));
                }
                Op::Delete(k) => {
                    let existed = shard.delete(&[k], now);
                    let expected = model.remove(&k).is_some();
                    assert!(existed == expected || may_evict && !existed);
                }
                Op::Expire(k, ttl) => {
                    let existed = shard.set_expiry(&[k], now + ttl, now);
                    assert!(existed == model.contains_key(&k) || may_evict && !existed);
                    if let Some(entry) = model.get_mut(&k) {
                        entry.1 = now + ttl;
                    }
                }
                Op::Wait(ms) => now += ms,
            }
            shard.check();
        }
    }

    /// Every entry with its value and expiry time.
    fn entries(shard: &Shard) -> BTreeMap<Vec<u8>, (Vec<u8>, u64)> {
        let mut entries = BTreeMap::new();
        for mut at in [shard.small.head, shard.main.head] {
            while at != NIL {
                let entry = shard.load(at);
                let key = shard.key(at, &entry).collect::<Vec<_>>().concat();
                let value = shard.value(at, &entry).collect::<Vec<_>>().concat();
                entries.insert(key, (value, entry.expires_at));
                at = entry.next;
            }
        }
        entries
    }

    proptest! {
        #[test]
        fn a_replica_that_replays_the_journal_is_identical(ops in prop::collection::vec(op(), 0..300)) {
            let memory = 10 * memory_for(0);
            let (mut primary, mut replica) = (Shard::new(memory, 1), Shard::new(memory, 2));
            primary.journal = Some(Vec::new());
            let mut now = 1000;
            for op in ops {
                match op {
                    Op::Get(k) => { primary.get(&[k], now); }
                    Op::Set(k, len, ttl) => {
                        let at = ttl.map_or(NEVER, |ttl| now + ttl);
                        primary.set(&[k], &vec![k; len], at, now).unwrap();
                    }
                    Op::Delete(k) => { primary.delete(&[k], now); }
                    Op::Expire(k, ttl) => { primary.set_expiry(&[k], now + ttl, now); }
                    Op::Wait(ms) => now += ms,
                }
                for op in primary.journal.replace(Vec::new()).unwrap() {
                    replica.replay(&resp::parse(&op).unwrap().unwrap().args);
                }
                replica.check();
                prop_assert_eq!(entries(&primary), entries(&replica));
                prop_assert_eq!(primary.used(), replica.used());
                prop_assert_eq!(replica.stats().evictions, 0);
            }
        }

        #[test]
        fn matches_a_plain_map_when_nothing_is_evicted(ops in prop::collection::vec(op(), 0..300)) {
            compare_with_model(ops, 1 << 20, false);
        }

        #[test]
        fn never_returns_an_old_value_under_eviction(ops in prop::collection::vec(op(), 0..300)) {
            compare_with_model(ops, 10 * memory_for(0), true);
        }
    }
}
