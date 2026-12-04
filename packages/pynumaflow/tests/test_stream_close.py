"""
A gRPC client that cancels a streaming RPC while the servicer is still sending responses
should not shut the servicer down.

gRPC calls aclose() on the servicer's async generator, which throws GeneratorExit at the
yield. Each case starts the real servicer on a grpc.aio server, reads the handshake and one
response, then cancels with many responses still queued.
"""

import asyncio
import tempfile
from datetime import datetime, UTC

import grpc
import pytest
from google.protobuf import timestamp_pb2

from pynumaflow.batchmapper import BatchResponse, BatchResponses
from pynumaflow.batchmapper.servicer.async_servicer import AsyncBatchMapServicer
from pynumaflow.mapper import Message, Messages
from pynumaflow.mapper._servicer._async_servicer import AsyncMapServicer
from pynumaflow.mapstreamer.servicer.async_servicer import AsyncMapStreamServicer
from pynumaflow.proto.mapper import map_pb2, map_pb2_grpc
from pynumaflow.proto.sourcer import source_pb2, source_pb2_grpc
from pynumaflow.proto.sourcetransformer import transform_pb2, transform_pb2_grpc
from pynumaflow.sourcer import Message as SourceMessage
from pynumaflow.sourcer import Offset, PartitionsResponse, PendingResponse, Sourcer
from pynumaflow.sourcer.servicer.async_servicer import AsyncSourceServicer
from pynumaflow.sourcetransformer import Message as TransformMessage
from pynumaflow.sourcetransformer import Messages as TransformMessages
from pynumaflow.sourcetransformer.servicer._async_servicer import SourceTransformAsyncServicer

N = 2000
PAYLOAD = b"x" * 4096  # large enough that the responses back up in gRPC's send buffer


def _ts() -> timestamp_pb2.Timestamp:
    t = timestamp_pb2.Timestamp()
    t.FromSeconds(1)
    return t


async def _map_handler(keys, datum):
    return Messages(*[Message(PAYLOAD, keys=keys) for _ in range(50)])


async def _map_stream_handler(keys, datum):
    for _ in range(N):
        yield Message(PAYLOAD, keys=keys)


async def _batch_map_handler(datums):
    responses = BatchResponses()
    async for d in datums:
        response = BatchResponse.from_id(d.id)
        response.append(Message(PAYLOAD, keys=d.keys))
        responses.append(response)
    return responses


async def _transform_handler(keys, datum):
    return TransformMessages(
        *[TransformMessage(PAYLOAD, event_time=datum.event_time, keys=keys) for _ in range(50)]
    )


class _ManySource(Sourcer):
    async def read_handler(self, datum, output):
        for i in range(datum.num_records):
            offset = Offset.offset_with_default_partition_id(str(i).encode())
            await output.put(
                SourceMessage(payload=PAYLOAD, offset=offset, event_time=datetime.now(UTC))
            )

    async def ack_handler(self, ack_request):
        pass

    async def nack_handler(self, nack_request):
        pass

    async def pending_handler(self):
        return PendingResponse(count=0)

    async def partitions_handler(self):
        return PartitionsResponse(partitions=[0])

    async def active_partitions_handler(self):
        return PartitionsResponse(partitions=[0])


def _map_requests(eot: bool = False):
    yield map_pb2.MapRequest(handshake=map_pb2.Handshake(sot=True))
    for i in range(N):
        req = map_pb2.MapRequest.Request(keys=["k"], value=b"v", event_time=_ts(), watermark=_ts())
        yield map_pb2.MapRequest(request=req, id=str(i))
    if eot:
        yield map_pb2.MapRequest(status=map_pb2.TransmissionStatus(eot=True))


def _transform_requests():
    yield transform_pb2.SourceTransformRequest(handshake=transform_pb2.Handshake(sot=True))
    for i in range(N):
        req = transform_pb2.SourceTransformRequest.Request(
            keys=["k"], value=b"v", event_time=_ts(), watermark=_ts(), id=str(i)
        )
        yield transform_pb2.SourceTransformRequest(request=req)


def _read_requests():
    yield source_pb2.ReadRequest(handshake=source_pb2.Handshake(sot=True))
    req = source_pb2.ReadRequest.Request(num_records=N, timeout_in_ms=1000)
    yield source_pb2.ReadRequest(request=req)


CASES = {
    "mapper": (
        lambda: AsyncMapServicer(handler=_map_handler),
        map_pb2_grpc.add_MapServicer_to_server,
        lambda ch: map_pb2_grpc.MapStub(ch).MapFn,
        _map_requests,
    ),
    "mapstreamer": (
        lambda: AsyncMapStreamServicer(handler=_map_stream_handler),
        map_pb2_grpc.add_MapServicer_to_server,
        lambda ch: map_pb2_grpc.MapStub(ch).MapFn,
        _map_requests,
    ),
    "batchmapper": (
        lambda: AsyncBatchMapServicer(handler=_batch_map_handler),
        map_pb2_grpc.add_MapServicer_to_server,
        lambda ch: map_pb2_grpc.MapStub(ch).MapFn,
        lambda: _map_requests(eot=True),
    ),
    "sourcetransformer": (
        lambda: SourceTransformAsyncServicer(handler=_transform_handler),
        transform_pb2_grpc.add_SourceTransformServicer_to_server,
        lambda ch: transform_pb2_grpc.SourceTransformStub(ch).SourceTransformFn,
        _transform_requests,
    ),
    "sourcer ReadFn": (
        lambda: AsyncSourceServicer(source_handler=_ManySource()),
        source_pb2_grpc.add_SourceServicer_to_server,
        lambda ch: source_pb2_grpc.SourceStub(ch).ReadFn,
        _read_requests,
    ),
}


@pytest.mark.parametrize("case", list(CASES))
def test_no_shutdown_when_grpc_client_cancels(case):
    make_servicer, add_to_server, rpc, requests = CASES[case]

    async def _run():
        open_stream = asyncio.Event()  # never set: the client keeps its request stream open

        async def _requests():
            for req in requests():
                yield req
            await open_stream.wait()

        # A short path: pytest's tmp_path can exceed the unix socket path limit on macOS.
        tmp = tempfile.TemporaryDirectory()
        sock = f"unix://{tmp.name}/stream.sock"
        servicer = make_servicer()
        shutdown_event = asyncio.Event()
        servicer.set_shutdown_event(shutdown_event)
        server = grpc.aio.server()
        add_to_server(servicer, server)
        server.add_insecure_port(sock)
        await server.start()
        read = 0
        try:
            async with grpc.aio.insecure_channel(sock) as channel:
                call = rpc(channel)(_requests())
                async for _ in call:
                    read += 1
                    if read == 2:  # the handshake and one result
                        call.cancel()
                        break
            # the cancelled stream must not leave servicer tasks running
            tasks = getattr(servicer, "background_tasks", None)
            if tasks is None:
                tasks = servicer._background_tasks
            async with asyncio.timeout(5):
                while tasks:
                    await asyncio.sleep(0.01)
        finally:
            await server.stop(None)
            tmp.cleanup()
        return read, shutdown_event.is_set(), servicer._error

    assert asyncio.run(_run()) == (2, False, None)
