#!/usr/bin/env python3
"""A cluster of 5 nodes with load and a simulated database, and a page to break it from.
scripts/demo.sh builds everything and starts this.

    demo.py [port of the page] [--check]

With --check, it kills a node through the page's interface, waits until the cluster heals, and ends."""
import asyncio, collections, http.server, json, os, random, signal, sys, threading, time, types, urllib.error, urllib.request

import redis
from redis.asyncio.cluster import ClusterNode, RedisCluster
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../examples"))
import failover_test
from fill_cache import FillCache, Unavailable
from overload_test import DB_CAPACITY, KEYS, TTL_MS, Database, unprotected

NODES, FIRST = 5, 7901
RATE = 300  # Requests per second.
FILL_LIMIT = 15  # For each node, so 75 for the cluster. The database can do 100.
HISTORY = 120  # Seconds that the page shows.
DONE = dict(kill="killed", restart="restarted", pause="paused", slow="slowed down", resume="resumed")
PAGE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "demo.html")


class Demo:
    def __init__(self):
        options = ["--fill-limit", str(FILL_LIMIT)]
        self.cluster = failover_test.Cluster(FIRST, options, NODES)
        self.condition = ["running"] * NODES  # What was done to each process.
        self.lock = threading.Lock()  # For `condition` and the processes.
        self.protected = True
        self.ended = threading.Event()
        self.shards, self.version, self.answers = [], 0, [False] * NODES
        self.seconds = collections.deque(maxlen=HISTORY)
        self.log = collections.deque(maxlen=30)

    def note(self, text):
        self.log.appendleft({"at": time.time(), "text": text})

    def act(self, node, action):
        """Returns whether this was possible."""
        with self.lock:
            process, now = self.cluster.processes[node], self.condition[node]
            if action == "kill" and now != "killed":
                process.kill()
                process.wait()
                self.condition[node] = "killed"
            elif action == "restart" and now == "killed":
                self.cluster.processes[node] = self.cluster.start(node)
                self.condition[node] = "running"
            elif action == "pause" and now == "running":
                process.send_signal(signal.SIGSTOP)
                self.condition[node] = "paused"
            elif action == "slow" and now == "running":
                self.condition[node] = "slow"
            elif action == "resume" and now in ("paused", "slow"):
                process.send_signal(signal.SIGCONT)
                self.condition[node] = "running"
            else:
                return False
        self.note(f"Node {node} was {DONE[action]}")
        return True

    def stutter(self):
        """Stops every slow node for 300 of every 350 ms."""
        while not self.ended.is_set():
            for sign, pause in [(signal.SIGSTOP, 0.3), (signal.SIGCONT, 0.05)]:
                with self.lock:
                    for process, condition in zip(self.cluster.processes, self.condition):
                        if condition == "slow":
                            process.send_signal(sign)
                time.sleep(pause)

    def watch(self):
        """Asks the nodes for the shard map and keeps the newest."""
        safe = None
        while not self.ended.is_set():
            for n, node in enumerate(self.cluster.direct):
                try:
                    info = node.info("shards")
                    self.answers[n] = True
                except redis.RedisError:
                    self.answers[n] = False
                    continue
                if info["map_version"] >= self.version:
                    self.version = info["map_version"]
                    self.shards = [
                        {name: info[f"shard{shard}"][name] for name in ("primary", "replica", "ready")}
                        for shard in range(64)
                    ]
            now = sum(shard["ready"] for shard in self.shards) == 64
            if safe is not None and now != safe:
                self.note("Every shard has two good copies" if now else "Some shards have only one good copy")
            safe = now
            time.sleep(0.2)

    async def load(self):
        nodes = [ClusterNode("127.0.0.1", FIRST + n) for n in range(NODES)]
        options = dict(protocol=2, socket_timeout=0.2, socket_connect_timeout=0.2, retry=Retry(NoBackoff(), 0))
        connection = RedisCluster(startup_nodes=nodes, **options)
        rng, db = random.Random(), Database()
        for n in range(KEYS):
            await connection.set(f"key:{n}", "v" * 100, px=rng.randrange(1, TTL_MS))
        cache = FillCache(connection)
        count = collections.Counter()

        async def request():
            key = f"key:{rng.randrange(KEYS)}"
            loaded = False

            async def load(key):
                nonlocal loaded
                loaded = True
                return await db.load(key)

            try:
                if self.protected:
                    await cache.get(key, load, TTL_MS)
                else:
                    await unprotected(connection, key, types.SimpleNamespace(load=load))
                count["loaded" if loaded else "hits"] += 1
            except (Unavailable, TimeoutError):
                count["failed"] += 1

        async def every_second():
            while True:
                await asyncio.sleep(1)
                self.seconds.append(
                    {
                        "at": time.time(),
                        "loads": len(db.arrivals),
                        "hits": 100 * count["hits"] / max(1, sum(count.values())),
                        "failed": count["failed"],
                    }
                )
                db.arrivals.clear()
                db.timeouts.clear()
                count.clear()

        reporter = asyncio.create_task(every_second())
        running = set()
        due = time.monotonic()
        while not self.ended.is_set():
            # After a pause of the whole machine, the missed requests are not sent all at once.
            due = max(due + 1 / RATE, time.monotonic() - 0.1)
            await asyncio.sleep(max(0, due - time.monotonic()))
            task = asyncio.create_task(request())
            running.add(task)
            task.add_done_callback(running.discard)
        reporter.cancel()
        await asyncio.wait(running, timeout=3)
        await connection.aclose()

    def state(self):
        return {
            "nodes": [
                {"condition": condition, "answers": answers, "port": FIRST + n}
                for n, (condition, answers) in enumerate(zip(self.condition, self.answers))
            ],
            "shards": self.shards,
            "seconds": list(self.seconds),
            "log": list(self.log),
            "protected": self.protected,
            "capacity": DB_CAPACITY,
            "limit": FILL_LIMIT * NODES,
            "rate": RATE,
        }


def handler(demo, port):
    hosts = {f"127.0.0.1:{port}", f"localhost:{port}"}

    class Handler(http.server.BaseHTTPRequestHandler):
        def answer(self, status, body=b"", kind="application/json"):
            self.send_response(status)
            self.send_header("Content-Type", kind)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            if self.headers.get("Host") not in hosts:
                self.answer(403)
            elif self.path == "/":
                with open(PAGE, "rb") as file:
                    self.answer(200, file.read(), "text/html; charset=utf-8")
            elif self.path == "/state":
                self.answer(200, json.dumps(demo.state()).encode())
            else:
                self.answer(404)

        def do_POST(self):
            # Other web pages can send requests here too, but not with this header.
            if self.headers.get("Host") not in hosts or self.headers.get("X-Demo") != "1":
                return self.answer(403)
            try:
                body = json.loads(self.rfile.read(min(int(self.headers["Content-Length"]), 1000)))
                if self.path == "/protected" and isinstance(body, bool):
                    demo.protected = body
                    demo.note("Database protection was turned " + ("on" if body else "off"))
                    return self.answer(204)
                if self.path == "/node" and body["node"] in range(NODES):
                    return self.answer(204 if demo.act(int(body["node"]), body["action"]) else 409)
            except (ValueError, TypeError, KeyError):
                pass
            self.answer(400)

        def log_message(self, *_):
            pass

    return Handler


def check(demo, port):
    """Fails unless the page works, a node can be killed from it, and the cluster heals."""

    def call(path, body=None, headers={"X-Demo": "1"}):
        data = None if body is None else json.dumps(body).encode()
        request = urllib.request.Request(f"http://127.0.0.1:{port}{path}", data, headers)
        with urllib.request.urlopen(request, timeout=5) as reply:
            return reply.read()

    def wait(what, condition):
        end = time.monotonic() + 60
        while not condition(json.loads(call("/state"))):
            assert time.monotonic() < end, what
            time.sleep(0.1)

    healthy = lambda state: sum(s["ready"] for s in state["shards"]) == 64
    has_work = lambda state: 1 in [s["primary"] for s in state["shards"]]
    assert b"<title>" in call("/")
    wait("the cluster does not start", lambda state: healthy(state) and len(state["seconds"]) > 3)
    for headers in ({}, {"X-Demo": "1", "Host": "evil.example"}):
        try:
            call("/node", {"node": 1, "action": "kill"}, headers)
            raise SystemExit("a foreign page can kill nodes")
        except urllib.error.HTTPError as error:
            assert error.code == 403
    call("/node", {"node": 1, "action": "kill"})
    wait("no failover", lambda state: healthy(state) and not has_work(state))
    call("/node", {"node": 1, "action": "restart"})
    wait("the node gets no work", lambda state: healthy(state) and has_work(state))
    seconds = json.loads(call("/state"))["seconds"]
    assert max(s["loads"] for s in seconds) <= DB_CAPACITY, seconds
    print("demo check passed")


def main():
    arguments = [a for a in sys.argv[1:] if a != "--check"]
    port = int(arguments[0]) if arguments else 8080
    demo = Demo()
    try:
        server = http.server.ThreadingHTTPServer(("127.0.0.1", port), handler(demo, port))
        demo.cluster.wait(demo.cluster.replicated)
        workers = [demo.stutter, demo.watch, server.serve_forever, lambda: asyncio.run(demo.load())]
        for worker in workers:
            threading.Thread(target=worker, daemon=True).start()
        if "--check" in sys.argv:
            check(demo, port)
        else:
            print(f"Open http://127.0.0.1:{port}  (Ctrl-C stops everything)", flush=True)
            signal.pause()
    except KeyboardInterrupt:
        pass
    finally:
        demo.ended.set()
        time.sleep(0.4)  # The other threads stop touching the processes.
        demo.cluster.stop()


if __name__ == "__main__":
    main()
