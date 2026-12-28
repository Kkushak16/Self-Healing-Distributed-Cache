//! Finds slow nodes. A node can answer the failure detector while the requests of clients hang, so
//! nodes also time real requests to each other.

/// A request that takes this long is slow. Nodes share a private network, where 1 ms is normal.
pub const SLOW_MS: u64 = 100;
pub const PROBE_MS: u64 = 200;
/// How many of the newest requests count, and how many of them must be slow.
const WINDOW: u32 = 10;
const SLOW: u32 = 5;

/// The newest requests to each node, one bit each: 1 is slow.
pub struct Latency(Vec<u32>);

impl Latency {
    pub fn new(nodes: usize) -> Self {
        Self(vec![0; nodes])
    }

    pub fn record(&mut self, node: usize, took_ms: u64) {
        let bits = &mut self.0[node];
        *bits = (*bits << 1 | u32::from(took_ms >= SLOW_MS)) & ((1 << WINDOW) - 1);
    }

    /// The node refuses connections. Whether it is dead is for others to say.
    pub fn forget(&mut self, node: usize) {
        self.0[node] = 0;
    }

    pub fn slow(&self) -> Vec<usize> {
        let slow = |&node: &usize| self.0[node].count_ones() >= SLOW;
        (0..self.0.len()).filter(slow).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_node_is_slow_only_while_half_of_its_requests_are() {
        let mut latency = Latency::new(2);
        for i in 0..40 {
            latency.record(1, if i % 3 == 0 { SLOW_MS } else { 1 });
            assert_eq!(latency.slow(), []);
        }
        (0..SLOW).for_each(|_| latency.record(1, SLOW_MS));
        assert_eq!(latency.slow(), [1]);
        (0..WINDOW).for_each(|_| latency.record(1, SLOW_MS - 1));
        assert_eq!(latency.slow(), []);
    }
}
