import asyncio
import functools
import os
import subprocess
import uuid
from collections.abc import AsyncIterator
from contextlib import suppress
from pathlib import Path

import pytest

from pynumaflow_lite import session_reducer

CARGO_ROOT = Path(__file__).resolve().parent.parent


class Counter(session_reducer.SessionReducer):
    def __init__(self, initial: int = 0) -> None:
        self.counter = initial

    async def session_reduce(
        self, keys: list[str], datums: AsyncIterator[session_reducer.Datum]
    ) -> AsyncIterator[session_reducer.Message]:
        async for _ in datums:
            self.counter += 1
        yield session_reducer.Message(str(self.counter).encode(), keys=keys)

    async def accumulator(self) -> bytes:
        return str(self.counter).encode()

    async def merge_accumulator(self, accumulator: bytes) -> None:
        self.counter += int(accumulator)


async def _datums(count: int) -> AsyncIterator[session_reducer.Datum]:
    for _ in range(count):
        yield session_reducer.Datum(keys=["key"], value=b"value")


def test_session_reducer_can_be_unit_tested_without_server():
    async def run() -> list[session_reducer.Message]:
        merged_away = Counter(initial=10)
        merged = Counter()
        await merged.merge_accumulator(await merged_away.accumulator())
        return [message async for message in merged.session_reduce(["key"], _datums(2))]

    assert asyncio.run(run()) == [session_reducer.Message(b"12", keys=["key"])]


def test_session_reduce_server_rejects_session_reducer_instance():
    with pytest.raises(TypeError, match="not an instance"):
        session_reducer.SessionReduceAsyncServer(Counter())


def test_session_reduce_server_rejects_non_callable():
    with pytest.raises(TypeError, match="must be a SessionReducer factory"):
        session_reducer.SessionReduceAsyncServer("Counter")


async def _run_session_reduce_client(sock_path: Path) -> subprocess.CompletedProcess[str]:
    return await asyncio.to_thread(
        subprocess.run,
        ["cargo", "run", "--quiet", "--bin", "test_session_reduce", "--", str(sock_path)],
        cwd=CARGO_ROOT,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )


async def _exercise_server(
    tmp_path: Path,
    handler,
    clients: list[subprocess.CompletedProcess[str]] | None = None,
) -> None:
    path_id = f"{tmp_path.name[:12]}-{uuid.uuid4().hex[:12]}"
    sock_path = Path(f"/tmp/pnl-{path_id}.sock")
    server_info_path = Path(f"/tmp/pnl-{path_id}.info")
    server = session_reducer.SessionReduceAsyncServer(
        handler,
        sock_file=str(sock_path),
        server_info_file=str(server_info_path),
    )

    try:
        async with server:
            client = await _run_session_reduce_client(sock_path)
            if clients is not None:
                clients.append(client)
    finally:
        for path in (sock_path, server_info_path):
            with suppress(FileNotFoundError):
                os.unlink(path)


def test_session_reduce_server_creates_session_reducer_from_factory(tmp_path: Path):
    # The test client opens, appends to, merges, expands, and closes sessions,
    # and checks the counts.
    clients: list[subprocess.CompletedProcess[str]] = []
    asyncio.run(_exercise_server(tmp_path, functools.partial(Counter, initial=0), clients))

    [client] = clients
    assert client.returncode == 0, client.stderr


def test_session_reduce_server_propagates_session_reduce_exception(tmp_path: Path):
    class Failing(Counter):
        async def session_reduce(self, keys, datums):
            async for _datum in datums:
                raise RuntimeError("session reduce exploded")
            yield session_reducer.Message(b"unreachable")

    clients: list[subprocess.CompletedProcess[str]] = []
    with pytest.raises(RuntimeError, match="session reduce exploded"):
        asyncio.run(_exercise_server(tmp_path, Failing, clients))

    # The client must get a gRPC error, not an empty result.
    [client] = clients
    assert client.returncode != 0


def test_session_reduce_server_propagates_factory_exception(tmp_path: Path):
    def factory():
        raise RuntimeError("factory exploded")

    with pytest.raises(RuntimeError, match="factory exploded"):
        asyncio.run(_exercise_server(tmp_path, factory))


def test_session_reduce_server_propagates_accumulator_exception(tmp_path: Path):
    class Failing(Counter):
        async def accumulator(self) -> bytes:
            raise RuntimeError("accumulator exploded")

    with pytest.raises(RuntimeError, match="accumulator exploded"):
        asyncio.run(_exercise_server(tmp_path, Failing))


def test_session_reduce_server_propagates_merge_accumulator_exception(tmp_path: Path):
    class Failing(Counter):
        async def merge_accumulator(self, accumulator: bytes) -> None:
            raise RuntimeError("merge exploded")

    with pytest.raises(RuntimeError, match="merge exploded"):
        asyncio.run(_exercise_server(tmp_path, Failing))


def test_session_reduce_server_rejects_non_bytes_accumulator(tmp_path: Path):
    class Failing(Counter):
        async def accumulator(self):
            return self.counter

    with pytest.raises(TypeError, match="accumulator must return bytes, got int"):
        asyncio.run(_exercise_server(tmp_path, Failing))


def test_session_reduce_server_rejects_sync_merge_accumulator(tmp_path: Path):
    class Failing(Counter):
        def merge_accumulator(self, accumulator):
            self.counter += int(accumulator)

    with pytest.raises(TypeError, match="merge_accumulator must be an async function"):
        asyncio.run(_exercise_server(tmp_path, Failing))


def test_session_reduce_server_rejects_non_generator_session_reduce(tmp_path: Path):
    class Failing(Counter):
        async def session_reduce(self, keys, datums):
            return [session_reducer.Message(b"1")]

    with pytest.raises(TypeError, match="session_reduce must be an async generator"):
        asyncio.run(_exercise_server(tmp_path, Failing))


def test_session_reduce_server_rejects_non_message_item(tmp_path: Path):
    class Failing(Counter):
        async def session_reduce(self, keys, datums):
            async for _datum in datums:
                pass
            yield b"not a message"

    with pytest.raises(TypeError, match="session_reduce must yield Message, got bytes"):
        asyncio.run(_exercise_server(tmp_path, Failing))


def test_session_reduce_server_wait_ready_obeys_asyncio_timeout(tmp_path: Path):
    server = session_reducer.SessionReduceAsyncServer(Counter, sock_file=str(tmp_path / "nobody-listens.sock"))

    async def wait() -> None:
        async with asyncio.timeout(0.2):
            await server.wait_ready()

    with pytest.raises(TimeoutError):
        asyncio.run(wait())
