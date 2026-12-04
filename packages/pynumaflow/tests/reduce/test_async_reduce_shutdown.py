"""
Shutdown-event tests for the async Reduce servicer.

The ReduceFn method has two try/except blocks where we added shutdown handling:
  1. During request iteration (datum_generator loop)
  2. During task result collection (awaiting futures)

Tests verify that:
  - CancelledError sets shutdown_event but does NOT store an error
  - Handler errors set shutdown_event AND store the error
  - The client closing the response stream (GeneratorExit) does neither
"""

import asyncio
import tempfile
from collections.abc import AsyncIterable
from unittest import mock

import grpc
from google.protobuf import timestamp_pb2

from pynumaflow.proto.reducer import reduce_pb2, reduce_pb2_grpc
from pynumaflow.reducer.async_server import get_handler
from pynumaflow.reducer.servicer.async_servicer import AsyncReduceServicer
from pynumaflow.reducer._dtypes import (
    Datum,
    Messages,
    Message,
    Metadata,
    Reducer,
)

# ---------------------------------------------------------------------------
# Minimal handler — never raises on its own.
# ---------------------------------------------------------------------------


class _StubReducer(Reducer):
    async def handler(
        self, keys: list[str], datums: AsyncIterable[Datum], md: Metadata
    ) -> Messages:
        async for _ in datums:
            pass
        return Messages(Message(b"done", keys=keys))


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _ts(seconds: int) -> timestamp_pb2.Timestamp:
    t = timestamp_pb2.Timestamp()
    t.FromSeconds(seconds)
    return t


def _window_requests(count: int = 3):
    """One window: an OPEN request followed by APPENDs."""
    window = reduce_pb2.Window(start=_ts(0), end=_ts(60), slot="slot-0")
    events = [reduce_pb2.ReduceRequest.WindowOperation.Event.OPEN] + [
        reduce_pb2.ReduceRequest.WindowOperation.Event.APPEND
    ] * (count - 1)
    for i, event in enumerate(events):
        yield reduce_pb2.ReduceRequest(
            payload=reduce_pb2.ReduceRequest.Payload(
                keys=["k"], value=f"v{i}".encode(), event_time=_ts(1), watermark=_ts(1)
            ),
            operation=reduce_pb2.ReduceRequest.WindowOperation(event=event, windows=[window]),
        )


async def _async_requests(count: int = 3):
    for r in _window_requests(count):
        yield r


class _ManyMessagesReducer(Reducer):
    """Returns more messages than a client may read, so the stream can close mid-window."""

    async def handler(
        self, keys: list[str], datums: AsyncIterable[Datum], md: Metadata
    ) -> Messages:
        async for _ in datums:
            pass
        return Messages(*[Message(b"x" * 1024, keys=keys) for _ in range(500)])


async def _collect(async_gen):
    """Drain an async generator and return the collected items."""
    results = []
    async for item in async_gen:
        results.append(item)
    return results


# ---------------------------------------------------------------------------
# Test 1: CancelledError during request iteration
#
# We feed the servicer a request iterator that raises CancelledError.
# This exercises the first except block in ReduceFn.
# ---------------------------------------------------------------------------


def test_shutdown_on_cancelled_error():
    """CancelledError during request iteration should set shutdown_event
    but NOT store an error."""

    async def _run():
        servicer = AsyncReduceServicer(handler=_StubReducer)
        shutdown_event = asyncio.Event()
        servicer.set_shutdown_event(shutdown_event)

        # An async iterator that immediately raises CancelledError,
        # simulating SIGTERM arriving while reading from the gRPC stream.
        async def _cancelled_request_iter():
            raise asyncio.CancelledError()
            yield  # make it an async generator

        ctx = mock.MagicMock()
        await _collect(servicer.ReduceFn(_cancelled_request_iter(), ctx))

        assert shutdown_event.is_set()
        assert servicer._error is None

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# Test 2: Handler raises a real error during request iteration
#
# We feed a request iterator that raises RuntimeError.
# This exercises the BaseException except block in the first try.
# ---------------------------------------------------------------------------


def test_shutdown_on_handler_error():
    """A real exception during request iteration should set shutdown_event
    AND store the error."""

    async def _run():
        servicer = AsyncReduceServicer(handler=_StubReducer)
        shutdown_event = asyncio.Event()
        servicer.set_shutdown_event(shutdown_event)

        async def _error_request_iter():
            raise RuntimeError("reduce iteration blew up")
            yield

        ctx = mock.MagicMock()
        await _collect(servicer.ReduceFn(_error_request_iter(), ctx))

        assert shutdown_event.is_set()
        assert servicer._error is not None
        assert "reduce iteration blew up" in repr(servicer._error)

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# Test 3: the client closes the response stream before reading every response
#
# gRPC calls .aclose() on ReduceFn, which throws GeneratorExit at the yield.
# That is the stream ending, not a UDF error.
# ---------------------------------------------------------------------------


def test_no_shutdown_when_stream_closed():
    """aclose() after the first response should neither set shutdown_event
    nor store an error."""

    async def _run():
        servicer = AsyncReduceServicer(handler=get_handler(_StubReducer, (), {}))
        shutdown_event = asyncio.Event()
        servicer.set_shutdown_event(shutdown_event)

        gen = servicer.ReduceFn(_async_requests(), mock.MagicMock())
        first = await gen.__anext__()
        assert first.result.value == b"done"
        await gen.aclose()

        assert not shutdown_event.is_set()
        assert servicer._error is None

    asyncio.run(_run())


def test_shutdown_on_error_at_yield():
    """A real exception at the same yield point still sets shutdown_event
    and stores the error."""

    async def _run():
        servicer = AsyncReduceServicer(handler=get_handler(_StubReducer, (), {}))
        shutdown_event = asyncio.Event()
        servicer.set_shutdown_event(shutdown_event)

        gen = servicer.ReduceFn(_async_requests(), mock.MagicMock())
        await gen.__anext__()
        try:
            await gen.athrow(RuntimeError("boom at yield"))
        except StopAsyncIteration:
            pass

        assert shutdown_event.is_set()
        assert "boom at yield" in repr(servicer._error)

    asyncio.run(_run())


def test_no_shutdown_when_grpc_client_cancels():
    """Over a real gRPC channel: the client cancels after one response.
    Reading every response is the control."""

    async def _run(cancel: bool):
        # A short path: pytest's tmp_path can exceed the unix socket path limit on macOS.
        sock = f"unix://{tempfile.mkdtemp()}/reduce.sock"
        servicer = AsyncReduceServicer(handler=get_handler(_ManyMessagesReducer, (), {}))
        shutdown_event = asyncio.Event()
        servicer.set_shutdown_event(shutdown_event)
        server = grpc.aio.server()
        reduce_pb2_grpc.add_ReduceServicer_to_server(servicer, server)
        server.add_insecure_port(sock)
        await server.start()
        read = 0
        try:
            async with grpc.aio.insecure_channel(sock) as channel:
                call = reduce_pb2_grpc.ReduceStub(channel).ReduceFn(_window_requests())
                async for _ in call:
                    read += 1
                    if cancel:
                        call.cancel()
                        break
            await asyncio.sleep(0.5)  # let the server finish with the closed stream
        finally:
            await server.stop(None)
        return read, shutdown_event.is_set(), servicer._error

    read, shut, err = asyncio.run(_run(cancel=False))
    assert (read, shut, err) == (501, False, None)  # 500 results and the window EOF

    read, shut, err = asyncio.run(_run(cancel=True))
    assert (read, shut, err) == (1, False, None)
