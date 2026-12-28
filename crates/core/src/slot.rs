//! Maps a key to its slot and shard, using the same rule as Redis Cluster.

pub const SLOTS: u16 = 16_384;
pub const SHARDS: u16 = 64;
pub const SLOTS_PER_SHARD: u16 = SLOTS / SHARDS;

/// CRC16/XMODEM: polynomial 0x1021, initial value 0.
fn crc16(bytes: &[u8]) -> u16 {
    bytes.iter().fold(0, |crc, &byte| {
        (0..8).fold(crc ^ (u16::from(byte) << 8), |crc, _| {
            let shifted = crc << 1;
            if crc & 0x8000 == 0 {
                shifted
            } else {
                shifted ^ 0x1021
            }
        })
    })
}

/// If the key has a non-empty `{tag}`, only the first tag is hashed, so related keys share a slot.
fn hashed_part(key: &[u8]) -> &[u8] {
    let Some(open) = key.iter().position(|&b| b == b'{') else {
        return key;
    };
    let rest = &key[open + 1..];
    match rest.iter().position(|&b| b == b'}') {
        Some(len) if len > 0 => &rest[..len],
        _ => key,
    }
}

pub fn slot_of(key: &[u8]) -> u16 {
    crc16(hashed_part(key)) % SLOTS
}

pub fn shard_of(slot: u16) -> u16 {
    slot / SLOTS_PER_SHARD
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc_matches_the_reference_value_in_the_redis_cluster_spec() {
        assert_eq!(crc16(b"123456789"), 0x31C3);
    }

    #[test]
    fn slots_match_redis_cluster_keyslot() {
        // Examples from the Redis CLUSTER KEYSLOT documentation.
        assert_eq!(slot_of(b"somekey"), 11_058);
        assert_eq!(slot_of(b"foo{hash_tag}"), 2_515);
        assert_eq!(slot_of(b"bar{hash_tag}"), 2_515);
    }

    #[test]
    fn hash_tag_edge_cases_follow_the_redis_cluster_spec() {
        assert_eq!(
            hashed_part(b"{user1000}.following"),
            b"user1000",
            "plain tag"
        );
        assert_eq!(
            hashed_part(b"foo{}{bar}"),
            b"foo{}{bar}",
            "empty first tag hashes the whole key"
        );
        assert_eq!(
            hashed_part(b"foo{{bar}}zap"),
            b"{bar",
            "first open brace to first close brace"
        );
        assert_eq!(hashed_part(b"foo{bar}{zap}"), b"bar", "only the first tag");
        assert_eq!(hashed_part(b"foo{bar"), b"foo{bar", "unclosed tag");
        assert_eq!(hashed_part(b""), b"", "empty key");
    }

    #[test]
    fn every_shard_owns_the_same_number_of_slots() {
        let mut counts = [0; SHARDS as usize];
        for slot in 0..SLOTS {
            counts[usize::from(shard_of(slot))] += 1;
        }
        assert!(counts.iter().all(|&n| n == SLOTS_PER_SHARD));
    }
}
