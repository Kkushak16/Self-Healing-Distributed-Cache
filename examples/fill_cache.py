"""Reads through the cache without ever overloading the database behind it (pip install redis).

    cache = FillCache(RedisCluster(host="10.0.0.1", port=7001, protocol=2))
    user = await cache.get("user:1", load_user, ttl_ms=60_000)

One rule protects the database: no token, no load. If the cache cannot be reached, a request fails
after a short time. It does not go to the database, because all other requests would do the same.
"""

import asyncio
import random
import time

import redis
from redis.exceptions import RedisClusterException

# The second one, for a cluster that is gone completely, is not a RedisError.
CACHE_ERRORS = (redis.RedisError, RedisClusterException, TimeoutError)


class Unavailable(Exception):
    """The value is not in the cache, and it could not be loaded in time."""


class FillCache:
    def __init__(self, cluster, deadline=1.0, command_timeout=0.25, retry_share=0.1):
        self.cluster = cluster
        self.deadline = deadline
        # Needed besides the socket timeouts: while nodes are down, requests wait for each other in
        # the client, which looks for the new owners.
        self.command_timeout = command_timeout
        # Every request earns a share of a retry. In a long outage, most requests then fail at once
        # and do not add load with retries.
        self.retry_share = retry_share
        self.retries = 10.0

    async def get(self, key, load, ttl_ms):
        """Returns the cached value, or awaits `load(key)` if this client may load it."""
        self.retries = min(self.retries + self.retry_share, 10.0)
        end = time.monotonic() + self.deadline
        while True:
            try:
                kind, value = await self._run("FILL.GET", key)
            except CACHE_ERRORS as error:
                if self.retries < 1:
                    raise Unavailable("the cache does not answer") from error
                self.retries -= 1
                kind, value = b"WAIT", 50
            if kind == b"HIT":
                return value
            if kind == b"LOAD":
                return await self._load(key, load, value, ttl_ms)
            # Not all at the same moment.
            wait = value / 1000 * random.uniform(0.5, 1.5)
            if time.monotonic() + wait > end:
                raise Unavailable("no permission to load in time")
            await asyncio.sleep(wait)

    async def _load(self, key, load, token, ttl_ms):
        try:
            value = await load(key)
        except Exception:
            # Lets the next client try now. Otherwise all wait until the token expires.
            await self._quietly("DEL", key)
            raise
        await self._quietly("FILL.SET", key, token, value, "PX", ttl_ms)
        return value

    async def _run(self, *command):
        return await asyncio.wait_for(self.cluster.execute_command(*command), self.command_timeout)

    async def _quietly(self, *command):
        try:
            await self._run(*command)
        except CACHE_ERRORS:
            pass  # The caller has its answer. The cache recovers without this command.
