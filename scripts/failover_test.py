#!/usr/bin/env python3
"""Kills and pauses nodes of real clusters and checks what clients see (pip install redis).
Run `cargo build --release` first. Every scenario has its own cluster of 3 nodes."""
import multiprocessing, os, shutil, signal, socket, statistics, subprocess, sys, tempfile, threading, time

import redis
from redis.cluster import ClusterNode, RedisCluster
from redis.crc import key_slot

NODES, KEYS, FIRST = 3, 2000, 7431
BINARY = os.path.join(os.path.dirname(os.path.abspath(__file__)), "../target/release/cache-node")
# A lease of 2 s, the leader's wait of 2.2 s, an election of up to 1 s, and slack for busy machines.
LIMIT = 8


def one_key_per_shard():
    keys = {}
    n = 0
    while len(keys) < 64:
        keys.setdefault(key_slot(b"shard:%d" % n) // 256, b"shard:%d" % n)
        n += 1
    return list(keys.values())


def serving(node):
    return node.execute_command("CLUSTER INFO")["cluster_state"] == "ok"


class Cluster:
    def __init__(self, first, options=(), count=NODES):
        self.ports = [first + n for n in range(count)]
        self.data = tempfile.mkdtemp()
        nodes = ",".join(f"127.0.0.1:{port}" for port in self.ports)
        self.commands = [
            [BINARY, "--listen", f"127.0.0.1:{port}", "--nodes", nodes, "--memory-mb", "128"]
            + ["--data-dir", f"{self.data}/{port}", *options]
            for port in self.ports
        ]
        self.processes = [self.start(n) for n in range(count)]
        self.direct = [redis.Redis(port=port, protocol=2, socket_timeout=0.3) for port in self.ports]
        self.owner = {}

    def start(self, n):
        log = open(f"{self.data}/{self.ports[n]}.log", "a")
        return subprocess.Popen(self.commands[n], stderr=log)

    def wait(self, ready, limit=30):
        end = time.monotonic() + limit
        while time.monotonic() < end:
            try:
                if ready():
                    return
            except redis.RedisError:
                pass
            time.sleep(0.05)
        for port in self.ports:
            print(port, open(f"{self.data}/{port}.log").read(), file=sys.stderr)
        raise AssertionError("the cluster is not ready")

    def replicated(self):
        info = [node.info() for node in self.direct]
        return sum(int(i["primary_shards"]) for i in info) == 64 and all(
            int(i["shards_without_ready_replica"]) == 0 and int(i["replication_log_bytes"]) == 0
            for i in info
        )

    def healed(self):
        """Every shard has two good copies, and every node has its share of the work."""
        shares = [int(node.info()["primary_shards"]) for node in self.direct]
        return self.replicated() and max(shares) - min(shares) <= 1

    def set(self, key, value, skip):
        """One attempt. Returns whether a node confirmed the write."""
        node = self.owner.get(key, 0)
        if node == skip:
            node = (node + 1) % len(self.ports)
        try:
            return bool(self.direct[node].set(key, value))
        except redis.exceptions.MovedError as moved:
            self.owner[key] = moved.port - self.ports[0]
        except redis.RedisError:
            self.owner[key] = (node + 1) % len(self.ports)
        return False

    def stop(self):
        for process in self.processes:
            process.kill()
            process.wait()
        shutil.rmtree(self.data)


class CarefulWriter(threading.Thread):
    """Writes to one node and waits for the copy each time, until the node is gone."""

    def __init__(self, cluster, node, shards):
        super().__init__()
        self.node, self.kept, self.times = cluster.direct[node], [], []
        self.owned = [key for key in shards if self.owns(key)]
        assert self.owned

    def owns(self, key):
        try:
            return self.node.exists(key) is not None
        except redis.exceptions.MovedError:
            return False

    def run(self):
        for n in range(1_000_000):
            # The braces keep the key in the shard of the name inside.
            key = b"{%s}%d" % (self.owned[n % len(self.owned)], n)
            start = time.monotonic()
            try:
                if self.node.pipeline(transaction=False).set(key, n).wait(1, 200).execute()[1] == 1:
                    self.kept.append((key, n))
                    self.times.append(time.monotonic() - start)
            except redis.RedisError:
                return


def scenario(first, victim, how, results):
    cluster = Cluster(first)
    try:
        cluster.wait(cluster.replicated)
        client = RedisCluster(startup_nodes=[ClusterNode("127.0.0.1", first)], protocol=2)
        for n in range(KEYS):
            assert client.set(f"key:{n}", n)
        shards = one_key_per_shard()
        for key in shards:
            assert client.set(key, "old")
        cluster.wait(cluster.replicated)

        # A connection from before the failure, as a client with an old map would have.
        old = socket.create_connection(("127.0.0.1", cluster.ports[victim]))
        writer = CarefulWriter(cluster, victim, shards)
        writer.start()
        time.sleep(0.5)
        start = time.monotonic()
        cluster.processes[victim].send_signal(how)
        waiting = set(shards)
        while waiting:
            assert time.monotonic() < start + LIMIT, f"{len(waiting)} shards take no writes"
            waiting = {key for key in waiting if not cluster.set(key, "new", victim)}
            time.sleep(0.01)
        outage = time.monotonic() - start

        if how == signal.SIGSTOP:
            # These wait in the paused node, which then wakes up with its old data.
            old.sendall(b"".join(b"*2\r\n$3\r\nGET\r\n$%d\r\n%s\r\n" % (len(k), k) for k in shards))
            cluster.processes[victim].send_signal(signal.SIGCONT)
            old.settimeout(1)
            answer = b""
            try:
                while part := old.recv(65536):
                    answer += part
            except (TimeoutError, ConnectionResetError):
                pass
            assert b"old" not in answer, "a paused node served old data"
        else:
            cluster.processes[victim].wait()
            cluster.processes[victim] = cluster.start(victim)
        cluster.wait(lambda: serving(cluster.direct[victim]))

        # A stock client that starts at a survivor finds every key that had reached the replica.
        client = RedisCluster(
            startup_nodes=[ClusterNode("127.0.0.1", cluster.ports[(victim + 1) % NODES])], protocol=2
        )
        lost = sum(client.get(f"key:{n}") != b"%d" % n for n in range(KEYS))
        assert lost == 0, f"{lost} replicated keys were lost"
        assert all(client.get(key) == b"new" for key in shards)
        writer.join()
        lost = sum(client.get(key) != b"%d" % n for key, n in writer.kept)
        assert writer.kept and lost == 0, f"{lost} of {len(writer.kept)} writes were lost after WAIT"
        results.put(
            f"{how.name} node {victim}: all shards took writes again after {outage:.1f} s, and "
            f"{len(writer.kept)} writes with WAIT were kept (median {statistics.median(writer.times) * 1000:.2f} ms)"
        )
    finally:
        cluster.stop()


def rolling_restart(first, results):
    """Kills every node once, one after the other. The copies must carry all data through it."""
    cluster = Cluster(first)
    try:
        cluster.wait(cluster.replicated)
        client = RedisCluster(host="127.0.0.1", port=first, protocol=2)
        pipe = client.pipeline()
        for n in range(20 * KEYS):
            pipe.set(f"key:{n}", f"{n}:" + "v" * (n % 500))
        assert all(pipe.execute())
        slowest = 0
        for node in range(NODES):
            cluster.wait(cluster.healed)
            cluster.processes[node].kill()
            cluster.processes[node].wait()
            start = time.monotonic()
            cluster.processes[node] = cluster.start(node)
            cluster.wait(lambda: serving(cluster.direct[node]))
            cluster.wait(cluster.healed, 60)
            slowest = max(slowest, time.monotonic() - start)
        client = RedisCluster(host="127.0.0.1", port=first, protocol=2)
        pipe = client.pipeline()
        for n in range(20 * KEYS):
            pipe.get(f"key:{n}")
        found = pipe.execute()
        lost = sum(v != (f"{n}:" + "v" * (n % 500)).encode() for n, v in enumerate(found))
        assert lost == 0, f"{lost} keys were lost"
        results.put(f"each node killed in turn: {20 * KEYS} keys kept, healed within {slowest:.1f} s")
    finally:
        cluster.stop()


def slow_node(first, victim, results):
    """Stops a node for 300 of every 350 ms. It answers everything, but slowly, so its lease goes on.
    The others must notice, and it must hand over its shards without losing a write."""
    cluster = Cluster(first)
    end = threading.Event()

    def stutter():
        while not end.is_set():
            cluster.processes[victim].send_signal(signal.SIGSTOP)
            time.sleep(0.3)
            cluster.processes[victim].send_signal(signal.SIGCONT)
            time.sleep(0.05)

    thread = threading.Thread(target=stutter)
    try:
        cluster.wait(cluster.replicated)
        client = RedisCluster(host="127.0.0.1", port=first, protocol=2)
        shards = one_key_per_shard()
        healthy = cluster.direct[(victim + 1) % NODES]

        def owned():
            slots = healthy.execute_command("CLUSTER SLOTS")
            ports = [value[2][1] if isinstance(value, list) else value["primary"][1] for value in (
                slots.values() if isinstance(slots, dict) else slots)]
            return ports.count(cluster.ports[victim])

        def slowest():
            times = []
            for key in shards:
                start = time.monotonic()
                assert client.get(key) == b"kept"
                times.append(time.monotonic() - start)
            return max(times) * 1000

        assert all(client.set(key, "kept") for key in shards) and owned()
        start = time.monotonic()
        thread.start()
        before = slowest()
        cluster.wait(lambda: owned() == 0, 20)
        moved = time.monotonic() - start
        slowest()  # The client learns the new owners.
        after = slowest()
        assert before > 100 and after < 100, f"slowest read: {before:.0f} ms, then {after:.0f} ms"
        end.set()
        thread.join()
        cluster.wait(cluster.healed, 60)
        slowest()
        results.put(
            f"slow node {victim}: lost its shards after {moved:.1f} s, "
            f"slowest read {before:.0f} ms before and {after:.0f} ms after"
        )
    finally:
        end.set()
        if thread.is_alive():
            thread.join()
        cluster.stop()


def restart(first, results):
    """Every node stops. The control group must remember its map, and the data is gone."""
    cluster = Cluster(first)
    try:
        cluster.wait(cluster.replicated)
        assert RedisCluster(host="127.0.0.1", port=first, protocol=2).set("key", "old")
        version = max(int(node.info()["map_version"]) for node in cluster.direct)
        for process in cluster.processes:
            process.kill()
            process.wait()
        start = time.monotonic()
        cluster.processes = [cluster.start(n) for n in range(NODES)]
        cluster.wait(cluster.replicated)
        outage = time.monotonic() - start
        assert min(int(node.info()["map_version"]) for node in cluster.direct) > version
        client = RedisCluster(host="127.0.0.1", port=first, protocol=2)
        assert client.get("key") is None and client.set("key", "new")
        results.put(f"all nodes killed: ready again after {outage:.1f} s")
    finally:
        cluster.stop()


def main():
    results = multiprocessing.Queue()
    # Any of the 3 nodes can lead the control group, so each one fails once.
    for how in [signal.SIGKILL, signal.SIGSTOP, None]:
        runs = [
            multiprocessing.Process(target=scenario, args=(FIRST + 10 * victim, victim, how, results))
            if how
            else multiprocessing.Process(target=slow_node, args=(FIRST + 10 * victim, victim, results))
            for victim in range(NODES)
        ]
        extra = {signal.SIGKILL: restart, signal.SIGSTOP: rolling_restart}.get(how)
        if extra:
            runs.append(multiprocessing.Process(target=extra, args=(FIRST + 10 * NODES, results)))
        [run.start() for run in runs]
        [run.join() for run in runs]
        if any(run.exitcode for run in runs):
            sys.exit("failover test failed")
    for _ in range(3 * NODES + 2):
        print(results.get())
    print("failover test passed")


if __name__ == "__main__":
    main()
