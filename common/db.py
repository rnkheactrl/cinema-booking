import asyncio
import socket
import time

import asyncpg

from common.log import log

UNAVAILABLE = (OSError, asyncio.TimeoutError, asyncpg.PostgresConnectionError, asyncpg.InterfaceError,
               asyncpg.CannotConnectNowError, asyncpg.ReadOnlySQLTransactionError, asyncpg.AdminShutdownError,
               asyncpg.InternalClientError)
CONFLICT = (asyncpg.SerializationError, asyncpg.DeadlockDetectedError)

dead_until: dict[str, float] = {}
probes: dict[str, asyncio.Semaphore] = {}


def detect_dead_peer(conn: asyncpg.Connection):
    s = conn._transport.get_extra_info("socket")
    s.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
    s.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPIDLE, 1)
    s.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, 1)
    s.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPCNT, 2)
    s.setsockopt(socket.IPPROTO_TCP, socket.TCP_USER_TIMEOUT, 3000)


async def connect(dsn: str, role: str = "primary", **kwargs) -> asyncpg.Connection:
    prefix, rest = dsn.rsplit("@", 1)
    hosts, database = rest.split("/", 1)
    nodes, fallback = hosts.split(","), None
    if len(nodes) == 1:
        return await asyncpg.connect(dsn, **kwargs)
    for node in nodes:
        async with probes.setdefault(node, asyncio.Semaphore(2)):
            if dead_until.get(node, 0) > time.monotonic():
                continue
            try:
                conn = await asyncpg.connect(f"{prefix}@{node}/{database}", **{**kwargs, "timeout": 2})
                detect_dead_peer(conn)
                is_standby = await conn.fetchval("SELECT pg_is_in_recovery()")
            except (OSError, asyncio.TimeoutError, asyncpg.PostgresError, asyncpg.InterfaceError) as e:
                dead_until[node] = time.monotonic() + 3
                log.info(f"node {node} is skipped for 3 s: {e!r}")
                continue
        if is_standby == (role == "prefer-standby"):
            if fallback:
                await fallback.close()
            return conn
        if role == "prefer-standby":
            fallback = conn
        else:
            await conn.close()
    if fallback:
        return fallback
    raise ConnectionError(f"no {role} node in {hosts}")


async def create_pool(dsn: str, role: str = "primary", max_size: int = 10, min_size: int = 1) -> asyncpg.Pool:
    for attempt in range(1, 61):
        try:
            return await asyncpg.create_pool(dsn, min_size=min_size, max_size=max_size, connect=connect, role=role,
                                             timeout=5, command_timeout=10, max_inactive_connection_lifetime=300)
        except Exception as e:
            log.info(f"waiting for database ({attempt}): {e!r}")
            await asyncio.sleep(2)
    raise RuntimeError("database is not reachable")


class Shards:
    def __init__(self):
        self.write: list[asyncpg.Pool] = []
        self.read: list[asyncpg.Pool] = []

    async def open(self, dsns: list[str], warm: int = 1):
        for dsn in dsns:
            self.write.append(await create_pool(dsn, "primary", 12, warm))
            self.read.append(await create_pool(dsn, "prefer-standby", 8, warm))

    async def close(self):
        for p in self.write + self.read:
            p.terminate()

    def __len__(self):
        return len(self.write)
