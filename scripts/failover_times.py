#!/usr/bin/env python3
"""How long is a shard without a primary when its node is killed? (pip install redis)
Run `cargo build --release` first. Kills random nodes of several clusters of 3, one kill at a time in
each, and measures from the kill to the first confirmed write of every shard that the node had."""
import multiprocessing, random, time

from failover_test import NODES, Cluster, one_key_per_shard

CLUSTERS, KILLS = 6, 5  # Side by side, and kills in each. A cluster needs about 12 s to heal.


def kills(first, results):
    cluster, rng = Cluster(first), random.Random(first)
    try:
        shards = one_key_per_shard()
        for _ in range(KILLS):
            cluster.wait(cluster.healed, 60)
            while not all([cluster.set(key, "old", None) for key in shards]):
                pass  # Learns the owners.
            time.sleep(rng.uniform(0, 1))  # Leases are renewed every 0.5 s.
            victim = rng.randrange(NODES)
            waiting = [key for key in shards if cluster.owner.get(key, 0) == victim]
            start, times = time.monotonic(), []
            cluster.processes[victim].kill()
            while waiting:
                assert time.monotonic() < start + 15, "no failover"
                for key in waiting[:]:
                    if cluster.set(key, "new", victim):
                        times.append(time.monotonic() - start)
                        waiting.remove(key)
                time.sleep(0.005)
            cluster.processes[victim].wait()
            cluster.processes[victim] = cluster.start(victim)
            results.put(times)
    finally:
        cluster.stop()


def main():
    results = multiprocessing.Queue()
    runs = [multiprocessing.Process(target=kills, args=(7701 + 10 * n, results)) for n in range(CLUSTERS)]
    [run.start() for run in runs]
    trials = [results.get(timeout=120) for _ in range(CLUSTERS * KILLS)]
    [run.join() for run in runs]
    for name, times in [
        (f"{sum(map(len, trials))} shards", sorted(t for trial in trials for t in trial)),
        (f"{len(trials)} kills, slowest shard of each", sorted(map(max, trials))),
    ]:
        at = lambda share: times[min(int(share * len(times)), len(times) - 1)]
        print(f"{name}: min {times[0]:.2f} s, median {at(0.5):.2f} s, p90 {at(0.9):.2f} s, max {times[-1]:.2f} s")
    for low in range(0, int(max(map(max, trials)) * 2) + 1):
        count = sum(low <= max(trial) * 2 < low + 1 for trial in trials)
        print(f"  {low / 2:.1f} to {low / 2 + 0.5:.1f} s  {'#' * count} {count or ''}")


if __name__ == "__main__":
    main()
