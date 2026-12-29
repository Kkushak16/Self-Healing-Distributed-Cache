#!/usr/bin/env python3
"""Shows what happens to a database when the cache in front of it fails (pip install redis).
Run `cargo build --release` first. Clients send the same requests twice: once with plain GET and SET,
once with the fill commands. The database is simulated. The cache is a real cluster of 3 nodes."""
import asyncio, collections, multiprocessing, os, random, sys, time

from redis.asyncio.cluster import RedisCluster
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../examples"))
import failover_test
from fill_cache import CACHE_ERRORS, FillCache, Unavailable

RATE = 500  # Requests per second.
KEYS = 1500
TTL_MS = 60_000  # So about 25 loads per second are normal.
DB_CAPACITY, DB_WORKERS = 100, 5  # Loads per second, 4 times what is normal, and how many run at once.
DB_TIMEOUT = 0.5
FILL_LIMIT = 25  # For each node, so 75 for the cluster.
FAIL_AT, END = 5, 25


class Database:
    """Serves a fixed number of loads per second. The rest wait in line, even if the client that
    asked has given up, as in a real database."""

    def __init__(self):
        # When each worker is done with all loads it has now. Calculated, not waited for, so that a
        # busy test machine does not look like a slow database.
        self.free_at = [0.0] * DB_WORKERS
        self.arrivals, self.timeouts = [], []

    async def load(self, key):
        now = time.monotonic()
        self.arrivals.append(now)
        worker = self.free_at.index(min(self.free_at))
        done = max(now, self.free_at[worker]) + DB_WORKERS / DB_CAPACITY
        self.free_at[worker] = done
        await asyncio.sleep(min(done - now, DB_TIMEOUT))
        if done - now > DB_TIMEOUT:
            self.timeouts.append(now + DB_TIMEOUT)
            raise TimeoutError
        return b"v" * 100

    def busiest_second(self):
        window, most = collections.deque(), 0
        for at in self.arrivals:
            window.append(at)
            while window[0] <= at - 1:
                window.popleft()
            most = max(most, len(window))
        return most


async def unprotected(cluster, key, db):
    """What most applications do: ask the database if the cache has nothing, and retry."""
    try:
        if (value := await asyncio.wait_for(cluster.get(key), 0.25)) is not None:
            return value
    except CACHE_ERRORS:
        pass
    for attempt in range(3):
        try:
            value = await db.load(key)
            break
        except TimeoutError:
            if attempt == 2:
                raise
    try:
        await asyncio.wait_for(cluster.set(key, value, px=TTL_MS), 0.25)
    except CACHE_ERRORS:
        pass
    return value


async def clients(cluster, port, protected, everything):
    connection = RedisCluster(
        host="127.0.0.1", port=port, protocol=2, socket_timeout=0.2, socket_connect_timeout=0.2,
        retry=Retry(NoBackoff(), 0),
    )
    rng, db = random.Random(1), Database()
    for n in range(KEYS):
        await connection.set(f"key:{n}", "v" * 100, px=rng.randrange(1, TTL_MS))
    await asyncio.to_thread(cluster.wait, cluster.replicated)
    cache = FillCache(connection)
    answered, failed = collections.Counter(), collections.Counter()
    start = time.monotonic()

    async def request():
        key = f"key:{rng.randrange(KEYS)}"
        second = int(time.monotonic() - start)
        try:
            if protected:
                await cache.get(key, db.load, TTL_MS)
            else:
                await unprotected(connection, key, db)
            answered[second] += 1
        except (Unavailable, TimeoutError):
            failed[second] += 1

    def fail():
        victims = cluster.processes if everything else cluster.processes[1:2]
        for process in victims:
            process.kill()
            process.wait()
        for n, process in enumerate(cluster.processes):
            if process in victims:
                cluster.processes[n] = cluster.start(n)

    running, broken = set(), False
    for n in range(RATE * END):
        await asyncio.sleep(max(0, start + n / RATE - time.monotonic()))
        if n == RATE * FAIL_AT:
            broken = asyncio.create_task(asyncio.to_thread(fail))
        task = asyncio.create_task(request())
        running.add(task)
        task.add_done_callback(running.discard)
    await broken
    late = time.monotonic() - start - END
    assert late < END / 5, f"{protected=} {everything=}: the test itself was {late:.1f} s too slow"
    if running:
        await asyncio.wait(running)
    await connection.aclose()
    before = sum(at < start + FAIL_AT for at in db.arrivals) / FAIL_AT
    slow_until = max((at - start - FAIL_AT for at in db.timeouts), default=0)
    loads = collections.Counter(int(at - start) for at in db.arrivals)
    # The last second in which fewer than 90% of the requests got their value from the cache.
    poor = [s for s in range(FAIL_AT, END) if answered[s] - loads[s] < 0.9 * RATE]
    recovered = max(poor, default=FAIL_AT - 1) + 1 - FAIL_AT
    return before, db.busiest_second(), len(db.timeouts), slow_until, sum(failed.values()), recovered


def scenario(first, protected, everything, results):
    cluster = failover_test.Cluster(first, ["--fill-limit", str(FILL_LIMIT)])
    try:
        cluster.wait(cluster.replicated)
        results.put((everything, protected, *asyncio.run(clients(cluster, first, protected, everything))))
    finally:
        cluster.stop()


def main():
    results = multiprocessing.Queue()
    runs = [
        multiprocessing.Process(target=scenario, args=(7531 + 10 * n, bool(n & 1), bool(n & 2), results))
        for n in range(4)
    ]
    # Two at a time, because the clients must keep up.
    for pair in (runs[:2], runs[2:]):
        [run.start() for run in pair]
        [run.join() for run in pair]
    if any(run.exitcode for run in runs):
        sys.exit("overload test failed")
    limit = FILL_LIMIT * failover_test.NODES
    print(f"{RATE} requests/s, {KEYS} keys. The database handles {DB_CAPACITY} loads/s. Limit: {limit}.")
    for everything, protected, before, busiest, timeouts, slow, failed, recovered in sorted(results.get() for _ in runs):
        print(
            f"{'all nodes killed' if everything else 'one node killed ':16}  "
            f"{'fill commands' if protected else 'plain GET/SET'}:  "
            f"loads/s before {before:3.0f}, busiest second {busiest:4}, "
            f"database timeouts {timeouts:5} (last after {slow:4.1f} s), failed requests {failed}, "
            + (f"hit rate 90% again after {recovered} s" if recovered < END - FAIL_AT else "hit rate stays under 90%")
        )
        if protected:
            # The limit holds when the nodes give out tokens. Delays on the way to the clients can
            # push a few of them together.
            assert busiest < DB_CAPACITY and timeouts == 0, "the protection does not work"
        else:
            assert busiest > DB_CAPACITY and timeouts > 0, "the test is too easy to show anything"
    print("overload test passed")


if __name__ == "__main__":
    main()
