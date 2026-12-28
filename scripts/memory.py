#!/usr/bin/env python3
"""Fills a server well past its limit with different value sizes, and fails if the process
uses more memory than the limit allows. Usage: memory.py [path to cache-node]"""
import multiprocessing, os, socket, subprocess, sys, time

LIMIT_MB, PORT, WORKERS = 256, 7402, 4
EXTRA_MB = 16  # for connection buffers and the program itself


def rss_mb(pid):
    with open(f"/proc/{pid}/status") as status:
        return next(int(l.split()[1]) / 1024 for l in status if l.startswith("VmRSS"))


def fill(job):
    worker, phase, size, count = job
    sock = socket.create_connection(("127.0.0.1", PORT))
    value = b"$%d\r\n%s\r\n" % (size, b"x" * size)
    batch = max(1, min(1000, 1_000_000 // size))
    for start in range(0, count, batch):
        keys = [b"%d:%d:%d" % (phase, worker, n) for n in range(start, start + batch)]
        sock.sendall(b"".join(b"*3\r\n$3\r\nSET\r\n$%d\r\n%s\r\n%s" % (len(k), k, value) for k in keys))
        left = 5 * batch
        while left:
            got = sock.recv(left)
            assert got and not got.startswith(b"-"), got
            left -= len(got)


def main():
    server = subprocess.Popen([sys.argv[1] if len(sys.argv) > 1 else "target/release/cache-node",
                               "--listen", f"127.0.0.1:{PORT}", "--memory-mb", str(LIMIT_MB)])
    try:
        time.sleep(0.5)
        ok, allowed = True, LIMIT_MB + EXTRA_MB
        with multiprocessing.Pool(WORKERS) as pool:
            # Small, then large, then small again: the hard case is memory kept from the last phase.
            for phase, size in enumerate([8, 1000, 100_000, 100, 8]):
                total = 2 * LIMIT_MB * 2**20 // (size + 150)
                pool.map(fill, [(w, phase, size, total // WORKERS) for w in range(WORKERS)])
                used = rss_mb(server.pid)
                ok &= used <= allowed
                print(f"{size:>7}-byte values: {used:6.0f} MB (allowed {allowed:.0f})", flush=True)
    finally:
        server.kill()
    sys.exit(0 if ok else "too much memory")


if __name__ == "__main__":
    main()
