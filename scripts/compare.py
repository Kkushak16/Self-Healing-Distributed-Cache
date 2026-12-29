#!/usr/bin/env python3
"""Compares cache-node with Valkey: same machine, same client (redis-benchmark), taken in turns.
Run `cargo build --release` first. Needs redis-benchmark, valkey-server and valkey-cli in the PATH.

Client and servers share the machine, and 50 connections send as fast as they get answers. So this
shows latency under full load. On a real network, the network is most of the latency.

Other programs only make results worse. So the table has the best of several runs for speed and
latency. The processor time of the servers for each command depends less on that: it is a median."""
import argparse, os, re, shutil, statistics, subprocess, tempfile, time

BINARY = os.path.join(os.path.dirname(os.path.abspath(__file__)), "../target/release/cache-node")
PORT = 7801
# Commands sent at once by a connection, and in total. 1 to 3 s each. redis-benchmark looks at
# the clock only every 0.25 s, so the rate of the shortest runs is exact to about 25%.
LOADS = [(1, 400_000), (16, 4_000_000)]
VALKEY = ["valkey-server", "--save", "", "--appendonly", "no", "--maxmemory-policy", "allkeys-lru"]


def valkey(port, data, *options):
    os.makedirs(f"{data}/{port}")
    return [*VALKEY, "--port", str(port), "--dir", f"{data}/{port}", "--maxmemory", "256mb", *options]


def nodes(data):
    listed = ",".join(f"127.0.0.1:{PORT + n}" for n in range(3))
    return [
        [BINARY, "--listen", f"127.0.0.1:{PORT + n}", "--nodes", listed, "--data-dir", f"{data}/{n}"]
        for n in range(3)
    ]


SETUPS = {
    "one server, cache-node": lambda data: [[BINARY, "--listen", f"127.0.0.1:{PORT}"]],
    "one server, Valkey": lambda data: [valkey(PORT, data)],
    "one server, Valkey, 4 I/O threads": lambda data: [valkey(PORT, data, "--io-threads", "4")],
    "3 shares with copies, cache-node": nodes,
    "3 shares with copies, Valkey": lambda data: [
        valkey(PORT + n, data, "--cluster-enabled", "yes") for n in range(6)
    ],
}


def cli(port, *command):
    return subprocess.run(["valkey-cli", "-p", str(port), *command], capture_output=True, text=True).stdout


def ready(name, processes):
    if "copies" not in name:
        return "PONG" in cli(PORT, "ping")
    infos = [cli(PORT + n, "info") + cli(PORT + n, "cluster", "info") for n in range(len(processes))]
    if "Valkey" in name:
        links = sum("master_link_status:up" in info for info in infos)
        return links == 3 and all("cluster_state:ok" in info for info in infos)
    placed = sum(int(n) for info in infos for n in re.findall(r"primary_shards:(\d+)", info))
    return placed == 64 and all("shards_without_ready_replica:0" in info for info in infos)


def processor_time(processes):
    """Seconds that the servers have used so far."""
    ticks = 0
    for process in processes:
        with open(f"/proc/{process.pid}/stat") as file:
            ticks += sum(map(int, file.read().rsplit(")", 1)[1].split()[11:13]))
    return ticks / os.sysconf("SC_CLK_TCK")


def measure(name, processes, which, pipeline, requests):
    """Returns requests per second, p50, p99 and p99.9 in ms, and processor time in microseconds."""
    command = ["redis-benchmark", "-p", str(PORT), "-t", which.lower(), "-d", "100", "-r", "100000"]
    command += ["-c", "50", "--threads", "4", "--precision", "3", "-P", str(pipeline), "-n", str(requests)]
    command += ["--cluster"] * ("copies" in name)
    before = processor_time(processes)
    text = subprocess.run(command, capture_output=True, text=True, timeout=60, check=True).stdout
    used = processor_time(processes) - before
    rate = float(re.search(r"throughput summary: ([\d.]+)", text)[1])
    points = [(float(p), float(ms)) for p, ms in re.findall(r"([\d.]+)% <= ([\d.]+) milliseconds", text)]
    at = lambda percent: min(ms for p, ms in points if p >= percent)
    return rate, at(50), at(99), at(99.9), used / requests * 1e6


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rounds", type=int, default=5)
    rounds = parser.parse_args().rounds
    print(cli(0, "--version").strip(), "|", f"{os.cpu_count()} threads", flush=True)
    results = {}
    for turn in range(rounds):
        for name in list(SETUPS)[turn % 5 :] + list(SETUPS)[: turn % 5]:
            data = tempfile.mkdtemp()
            quiet = dict(stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            processes = [subprocess.Popen(command, **quiet) for command in SETUPS[name](data)]
            try:
                end = time.monotonic() + 30
                if name == "3 shares with copies, Valkey":
                    for n in range(6):
                        while "PONG" not in cli(PORT + n, "ping"):
                            time.sleep(0.05)
                    hosts = [f"127.0.0.1:{PORT + n}" for n in range(6)]
                    options = ["--cluster-replicas", "1", "--cluster-yes"]
                    cli(PORT, "--cluster", "create", *hosts, *options)
                while not ready(name, processes):
                    assert time.monotonic() < end, f"{name} does not start"
                    time.sleep(0.1)
                for pipeline, requests in LOADS:
                    for command in ("SET", "GET"):
                        numbers = measure(name, processes, command, pipeline, requests)
                        results.setdefault((pipeline, command, name), []).append(numbers)
            finally:
                for process in processes:
                    process.kill()
                    process.wait()
                shutil.rmtree(data)
    print(f"{rounds} runs. Best rate and latency (ms), median processor time of the servers (microseconds).")
    for pipeline, _ in LOADS:
        for command in ("SET", "GET"):
            print(f"\n{f'{command}, {pipeline} at once':36} requests/s     p50     p99   p99.9   processor")
            for name in SETUPS:
                rate, p50, p99, p999, used = zip(*results[pipeline, command, name])
                print(
                    f"  {name:34} {max(rate):10,.0f} {min(p50):7.3f} {min(p99):7.3f} {min(p999):7.3f}"
                    f" {statistics.median(used):11.2f}"
                )


if __name__ == "__main__":
    main()
