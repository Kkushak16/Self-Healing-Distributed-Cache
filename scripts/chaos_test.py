#!/usr/bin/env python3
"""Random faults on a real cluster of 5 nodes, while clients check what they read (pip install redis).
Run `cargo build --release` first.

    chaos_test.py [seconds of faults] [seed]

Every node gets a network of its own on a virtual switch, so links can really be cut. This needs no
root, only Linux with user namespaces (or root, where these are turned off).

Each key has one writer, which writes rising numbers. All clients read it. At the end, every read is
compared with the writes that were confirmed before it began, as in the simulation:
- A shard that restarted empty may have lost everything.
- A shard that moved to its copy may lack only writes from the last 3 seconds before its old primary
  stopped (promise P2).
- Otherwise a read returns the newest confirmed write.
- A write that a copy had, as `WAIT` said, is never lost in a move (promise P7).
- A write that was lost never comes back. Two primaries at once would break this."""
import collections, os, random, re, shutil, signal, subprocess, sys, tempfile, threading, time

import redis
from redis.backoff import NoBackoff
from redis.crc import key_slot
from redis.retry import Retry

NODES, THREADS, KEYS = 5, 8, 80  # KEYS for each thread.
PORT = 7000
HEAL_LIMIT = 60
# 3 seconds, and the slack that a reply may have spent on its way to the client.
MAX_LOSS = 3.0 + 0.6
BINARY = os.path.join(os.path.dirname(os.path.abspath(__file__)), "../target/release/cache-node")


def sh(command, node=None):
    inside = ["nsenter", f"--net=/run/netns/n{node}"] if node is not None else []
    subprocess.run([*inside, "sh", "-ec", command], check=True)


def address(node):
    return f"10.9.0.{node + 1}"


class Cluster:
    def __init__(self):
        self.data = tempfile.mkdtemp()
        sh("mount -t tmpfs tmpfs /run; ip link set lo up; ip link add br0 type bridge")
        sh("ip addr add 10.9.0.254/24 dev br0; ip link set br0 up")
        for n in range(NODES):
            sh(f"ip netns add n{n}; ip link add v{n} type veth peer name eth0 netns n{n}")
            sh(f"ip link set v{n} master br0 up")
            sh(f"ip link set lo up; ip addr add {address(n)}/24 dev eth0; ip link set eth0 up", n)
        self.cuts = collections.Counter()
        self.lock = threading.Lock()
        self.processes = [self.start(n) for n in range(NODES)]

    def start(self, n):
        nodes = ",".join(f"{address(i)}:{PORT}" for i in range(NODES))
        command = ["nsenter", f"--net=/run/netns/n{n}", BINARY, "--listen", f"{address(n)}:{PORT}"]
        command += ["--nodes", nodes, "--memory-mb", "128", "--data-dir", f"{self.data}/{n}"]
        return subprocess.Popen(command, stderr=open(f"{self.data}/{n}.log", "a"))

    def cut(self, links, on):
        """Drops everything that `a` sends to `b`, or stops doing so. Faults can overlap."""
        with self.lock:
            for a, b in links:
                self.cuts[a, b] += 1 if on else -1
                if self.cuts[a, b] == (1 if on else 0):
                    sh(f"ip route {'add' if on else 'del'} blackhole {address(b)}/32", a)

    def shards(self, connection):
        """What a node knows about each shard: (epoch, born, primary, replica, ready, moving)."""
        text = connection.execute_command("INFO", "shards")
        text = text if isinstance(text, (str, bytes)) else repr(text)
        text = text.decode() if isinstance(text, bytes) else text
        found = re.findall(r"shard\d+:epoch=(\d+),born=(\d+),primary=(\d*),replica=(\d*),ready=(\d),moving=(\d)", text)
        assert len(found) == 64, text[:200]
        return [tuple(int(v) if v else None for v in row) for row in found]


def connect(timeout=0.5):
    options = dict(port=PORT, protocol=2, socket_timeout=timeout, socket_connect_timeout=timeout)
    connections = [redis.Redis(host=address(n), retry=Retry(NoBackoff(), 0), **options) for n in range(NODES)]
    for connection in connections:
        connection.set_response_callback("INFO", lambda reply, **_: reply)
    return connections


class Client(threading.Thread):
    """Reads and writes its own keys. `log` gets (key, kind, number, start, end, node), where kind is
    "ack" for a confirmed write, "unknown" for one without an answer, and "read"."""

    def __init__(self, number, end):
        super().__init__()
        self.keys = [f"key:{number}:{i}" for i in range(KEYS)]
        self.rng, self.end = random.Random(number), end
        self.nodes, self.owner = connect(), {}
        self.log, self.refused, self.version = [], 0, 0
        self.copied = set()  # (key, number) of the writes for which WAIT returned 1.

    def write(self, node, key):
        """Every other write waits for the copy."""
        if self.version % 2:
            return node.set(key, self.version)
        pipe = node.pipeline(transaction=False).set(key, self.version).wait(1, 100)
        stored, copies = pipe.execute(raise_on_error=False)
        if isinstance(stored, Exception):
            raise stored
        if copies == 1:
            self.copied.add((key, self.version))
        return stored

    def call(self, key, kind, command, tries=1):
        shard = key_slot(key.encode()) // 256
        for _ in range(tries):
            node, start = self.owner.get(shard, 0), time.monotonic()
            try:
                reply = command(self.nodes[node])
                number = self.version if kind == "ack" else int(reply) if reply else None
                self.log.append((key, kind, number, start, time.monotonic(), node))
                return True
            except redis.exceptions.MovedError as moved:
                self.owner[shard] = int(moved.host.split(".")[-1]) - 1
            except redis.exceptions.ResponseError:
                time.sleep(0.02)  # The node did not run it.
                self.owner[shard] = self.rng.randrange(NODES)
            except redis.RedisError:
                if kind == "ack":
                    self.log.append((key, "unknown", self.version, start, time.monotonic(), node))
                self.owner[shard] = self.rng.randrange(NODES)
            self.refused += 1
            if tries > 1:
                time.sleep(0.05)
        return False

    def run(self):
        while time.monotonic() < self.end:
            # Often a key of another client, which may know another primary.
            key = f"key:{self.rng.randrange(THREADS)}:{self.rng.randrange(KEYS)}"
            self.call(key, "read", lambda node: node.get(key))
            key = self.rng.choice(self.keys)
            self.version += 1
            self.call(key, "ack", lambda node: self.write(node, key))


def faults(cluster, rng, end, counts):
    """Starts a fault every few seconds. Each one ends by itself."""
    timers = []
    kinds = ["crash", "cut and crash", "pause", "isolated", "mute", "pair", "split", "stutter"]
    try:
        sh("tc qdisc add dev eth0 root netem delay 1ms; tc qdisc del dev eth0 root", 0)
        kinds.append("slow network")
    except subprocess.CalledProcessError:
        print("this kernel cannot delay packets (sch_netem), so no slow networks", flush=True)

    def later(delay, action):
        timer = threading.Timer(delay, action)
        timer.start()
        timers.append(timer)

    busy = set()  # Nodes that are down or paused. Another fault of this kind has to wait.
    while time.monotonic() < end:
        node = rng.randrange(NODES)
        # Often about as long as a lease, where mistakes would show.
        long = rng.choice([rng.uniform(0.2, 6), rng.uniform(1.8, 2.8), rng.uniform(4, 8)])
        kind = rng.choice(kinds)
        others = [n for n in range(NODES) if n != node]
        if kind in ("crash", "pause", "stutter", "cut and crash"):
            if node in busy:
                continue
            busy.add(node)
            process = cluster.processes[node]

            def crash(node=node, process=process, long=long):
                process.kill()
                process.wait()
                time.sleep(long)
                cluster.processes[node] = cluster.start(node)
                busy.discard(node)

            if kind == "crash":
                later(0, crash)
            elif kind == "cut and crash":  # The copies on the other node are out of date by then.
                links = [(node, rng.choice(others))]
                cluster.cut(links, True)
                later(5, crash)
                later(6, lambda links=links: cluster.cut(links, False))
            elif kind == "pause":
                process.send_signal(signal.SIGSTOP)

                def resume(node=node, process=process):
                    process.send_signal(signal.SIGCONT)
                    busy.discard(node)

                later(long, resume)
            else:

                def stutter(node=node, process=process, until=time.monotonic() + 2 * long):
                    while time.monotonic() < until:
                        process.send_signal(signal.SIGSTOP)
                        time.sleep(0.3)
                        process.send_signal(signal.SIGCONT)
                        time.sleep(0.05)
                    busy.discard(node)

                later(0, stutter)
        elif kind == "slow network":
            if ("net", node) in busy:
                continue
            busy.add(("net", node))
            sh("tc qdisc add dev eth0 root netem delay 200ms 50ms", node)

            def fast(node=node):
                sh("tc qdisc del dev eth0 root", node)
                busy.discard(("net", node))

            later(2 * long, fast)
        else:
            other = rng.choice(others)
            side = set(rng.sample(range(NODES), 2))
            links = {
                "isolated": [(node, n) for n in others] + [(n, node) for n in others],
                "mute": [(node, n) for n in others],  # It hears the others, but nobody hears it.
                "pair": [(node, other), (other, node)],
                "split": [(a, b) for a in range(NODES) for b in range(NODES) if (a in side) != (b in side)],
            }[kind]
            cluster.cut(links, True)
            later(long, lambda links=links: cluster.cut(links, False))
        counts[kind] += 1
        time.sleep(rng.uniform(1, 6))
    [timer.join() for timer in timers]


class Observer(threading.Thread):
    """Notes when each epoch of each shard is first seen on any node."""

    def __init__(self, cluster):
        super().__init__()
        self.cluster, self.nodes, self.done = cluster, connect(0.1), threading.Event()
        self.epochs = [{} for _ in range(64)]  # shard -> epoch -> (time, born, primary)

    def run(self):
        while not self.done.is_set():
            for connection in self.nodes:
                try:
                    shards = self.cluster.shards(connection)
                except redis.RedisError:
                    continue
                now = time.monotonic()
                for seen, (epoch, born, primary, *_) in zip(self.epochs, shards):
                    seen.setdefault(epoch, (now, born, primary))
            time.sleep(0.02)


def healed(cluster, nodes):
    """All nodes have the same map, every shard has two good copies, and the work is spread evenly."""
    try:
        maps = [cluster.shards(node) for node in nodes]
        waiting = [b"replication_log_bytes:0\r\n" not in node.execute_command("INFO") for node in nodes]
    except redis.RedisError:
        return False
    work = collections.Counter(primary for _, _, primary, *_ in maps[0])
    good = all(ready and not moving for *_, ready, moving in maps[0])
    return good and maps.count(maps[0]) == NODES and not any(waiting) and max(work.values()) - min(work.values()) <= 1 and len(work) == NODES


def judge(logs, epochs, copied):
    """Returns one entry for each time a key lost its newest value: how many seconds before the old
    primary's last reply that was written, or None if the shard restarted empty. Fails if a loss breaks
    the contract."""
    logs = sorted((entry for log in logs for entry in log), key=lambda entry: entry[4])
    replies = collections.defaultdict(list)  # (shard, node) -> times
    by_key = collections.defaultdict(list)
    for entry in logs:
        key, kind, _, _, end, node = entry
        by_key[key].append(entry)
        if kind != "unknown":
            replies[key_slot(key.encode()) // 256, node].append(end)
    lost, losses = {}, []  # `lost`: (key, number) -> when a client first saw that it was gone.
    for key, entries in by_key.items():
        shard = key_slot(key.encode()) // 256
        changes = sorted((epoch, *rest) for epoch, rest in epochs[shard].items() if epoch)
        confirmed, unknown = {}, set()  # `confirmed`: number -> (time, node), for writes that must be there.
        for _, kind, number, start, end, node in entries:
            if kind == "unknown":
                unknown.add(number)
                continue
            if kind == "ack":
                confirmed[number] = (end, node)
                continue
            where = f"{key} (shard {shard}) from node {node} at {end:.2f}. Epochs: {changes}"
            assert start < lost.get((key, number), end), f"read {number}, which was lost before: {where}"
            missing = sorted(n for n, (at, _) in confirmed.items() if n > (number or 0) and at < start)
            for wanted in missing:
                time_confirmed, by = confirmed.pop(wanted)
                if number in unknown:
                    continue  # A write without an answer may arrive late and replace a newer one.
                reasons = []
                for (_, _, old_born, old), (_, seen, born, _) in zip(changes, changes[1:]):
                    if not time_confirmed - 0.3 <= seen <= end + 0.5:
                        continue
                    if born != old_born:
                        reasons.append(None)
                    last = max((t for t in replies[shard, old] if t <= seen), default=time_confirmed)
                    # Only the node that confirmed a write may have had no time to copy it.
                    if old == by and last - time_confirmed <= MAX_LOSS:
                        reasons.append(max(0.0, last - time_confirmed))
                if (key, wanted) in copied:
                    reasons = [reason for reason in reasons if reason is None]
                assert reasons, f"read {number}, but node {by} confirmed {wanted} at {time_confirmed:.2f}: {where}"
                lost[key, wanted] = end
                loss = None if None in reasons else min(reasons)
            if missing and number not in unknown:
                losses.append(loss)  # Of the newest one. It had replaced the others anyway.
    return losses


def main():
    seconds = float(sys.argv[1]) if len(sys.argv) > 1 else 60
    seed = int(sys.argv[2]) if len(sys.argv) > 2 else random.randrange(1_000_000)
    print(f"seed {seed}: the same seed gives the same faults, but not the same timing", flush=True)
    cluster = Cluster()
    nodes = connect()
    observer = Observer(cluster)
    observer.daemon = True
    try:
        limit = time.monotonic() + 30
        while not healed(cluster, nodes):
            assert time.monotonic() < limit, "the cluster does not start"
            time.sleep(0.1)
        observer.start()
        start = time.monotonic()
        clients = [Client(n, start + seconds) for n in range(THREADS)]
        [client.start() for client in clients]
        counts = collections.Counter()
        faults(cluster, random.Random(seed), start + seconds, counts)
        quiet = time.monotonic()
        while not healed(cluster, nodes):
            assert time.monotonic() < quiet + HEAL_LIMIT, "the cluster does not heal"
            time.sleep(0.1)
        healing = time.monotonic() - quiet
        [client.join() for client in clients]
        for client in clients:
            for key in client.keys:
                assert client.call(key, "read", lambda node: node.get(key), 50), f"{key} cannot be read"
        observer.done.set()
        observer.join()
        copied = set().union(*(client.copied for client in clients))
        lost = judge([client.log for client in clients], observer.epochs, copied)
    except BaseException:
        for n in range(NODES):
            print(f"--- node {n}\n{open(f'{cluster.data}/{n}.log').read()[-1500:]}", file=sys.stderr)
        raise
    finally:
        [process.kill() for process in cluster.processes]
        shutil.rmtree(cluster.data)

    done = collections.Counter(entry[1] for client in clients for entry in client.log)
    refused = sum(client.refused for client in clients)
    changes = [(e, born) for seen in observer.epochs for e, (_, born, _) in seen.items()]
    empty = sum(epoch == born for epoch, born in changes) - 64
    ages = [age for age in lost if age is not None]
    print("faults:", ", ".join(f"{count} {kind}" for kind, count in sorted(counts.items())))
    print(f"{done['read']} reads and {done['ack']} confirmed writes ({len(copied)} with a copy), {refused} requests failed or were sent elsewhere")
    print(f"{len(changes) - 64 - empty} times a shard moved to its copy, {empty} times it restarted empty")
    print(
        f"keys that lost their value: {len(ages)} in moves (the oldest was written {max(ages, default=0):.2f} s before the "
        f"old primary's last reply), {len(lost) - len(ages)} in shards that restarted empty"
    )
    print(f"healed {healing:.1f} s after the last fault\nchaos test passed", flush=True)


if __name__ == "__main__":
    if os.environ.get("CHAOS_INSIDE"):
        main()
    else:
        user = [] if os.geteuid() == 0 else ["--user", "--map-root-user"]
        own = ["--net", "--mount", "--pid", "--fork", "--kill-child", "--mount-proc"]
        os.environ["CHAOS_INSIDE"] = "1"
        os.execvp("unshare", ["unshare", *user, *own, sys.executable, *sys.argv])
