#!/usr/bin/env python3
"""Checks a local 3-node cluster with a stock Redis Cluster client (pip install redis).
The client is given one node and has to find the others by itself."""
import os, signal, subprocess, sys, time

import redis
from redis.cluster import ClusterNode, RedisCluster

FIRST, NODES, KEYS = 7411, 3, 3000


def main():
    script = os.path.join(os.path.dirname(os.path.abspath(__file__)), "cluster.sh")
    servers = subprocess.Popen(["bash", script, str(NODES), str(FIRST)], start_new_session=True)
    try:
        direct = [redis.Redis(port=FIRST + n, protocol=2) for n in range(NODES)]
        for _ in range(600):
            try:
                if all(node.execute_command("CLUSTER INFO")["cluster_state"] == "ok" for node in direct):
                    break
            except redis.ConnectionError:
                assert servers.poll() is None, "the cluster did not start"
            time.sleep(0.2)
        client = RedisCluster(startup_nodes=[ClusterNode("127.0.0.1", FIRST)], protocol=2)
        assert len(client.get_primaries()) == NODES

        for n in range(KEYS):
            assert client.set(f"key:{n}", f"value:{n}", ex=1000)
        for n in range(KEYS):
            assert client.get(f"key:{n}") == f"value:{n}".encode()
        held = [int(node.info()["keys"]) for node in direct]
        assert sum(held) == KEYS and min(held) > KEYS / NODES * 0.8, held

        assert 0 < client.ttl("key:0") <= 1000
        assert client.delete("key:0") == 1 and client.get("key:0") is None
        assert client.set("{user}a", 1) and client.set("{user}b", 2)
        assert client.exists("{user}a", "{user}b") == 2
        pipe = client.pipeline()
        for n in range(1, 100):
            pipe.get(f"key:{n}")
        assert pipe.execute() == [f"value:{n}".encode() for n in range(1, 100)]

        # redis-cli knows no map, so from most nodes it must follow a redirect.
        for n in range(NODES):
            cli = ["redis-cli", "-c", "-p", str(FIRST + n), "get", "key:1"]
            assert subprocess.check_output(cli, text=True) == "value:1\n"
        print(f"cluster test passed, keys per node: {held}")
    finally:
        os.killpg(servers.pid, signal.SIGTERM)


if __name__ == "__main__":
    main()
