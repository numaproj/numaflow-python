import asyncio
from collections.abc import AsyncIterator

from google.protobuf import empty_pb2 as _empty_pb2
from pynumaflow.shared.asynciter import NonBlockingIterator

from pynumaflow._constants import _LOGGER, STREAM_EOF, ERR_UDF_EXCEPTION_STRING
from pynumaflow.mapper._dtypes import MapAsyncCallable, Datum, MapError, Message, Messages
from pynumaflow._metadata import _user_and_system_metadata_from_proto
from pynumaflow._nack import _nack_options_to_proto
from pynumaflow.proto.mapper import map_pb2, map_pb2_grpc
from pynumaflow.shared.server import update_context_err
from pynumaflow.types import NumaflowServicerContext


class AsyncMapServicer(map_pb2_grpc.MapServicer):
    """
    This class is used to create a new grpc Async Map Servicer instance.
    It implements the SyncMapServicer interface from the proto map.proto file.
    Provides the functionality for the required rpc methods.
    """

    def __init__(
        self,
        handler: MapAsyncCallable,
    ):
        self.background_tasks = set()
        self.__map_handler: MapAsyncCallable = handler
        self._shutdown_event: asyncio.Event | None = None
        self._error: BaseException | None = None

    def set_shutdown_event(self, event: asyncio.Event):
        """Wire up the shutdown event created by the server's aexec() coroutine."""
        self._shutdown_event = event

    async def MapFn(
        self,
        request_iterator: AsyncIterator[map_pb2.MapRequest],
        context: NumaflowServicerContext,
    ) -> AsyncIterator[map_pb2.MapResponse]:
        """
        Applies a function to each datum element.
        The pascal case function name comes from the proto map_pb2_grpc.py file.
        """
        # proto repeated field(keys) is of type google._upb._message.RepeatedScalarContainer
        # we need to explicitly convert it to list
        try:
            # The first message to be received should be a valid handshake
            req = await request_iterator.__anext__()
            # check if it is a valid handshake req
            if not (req.handshake and req.handshake.sot):
                raise MapError("MapFn: expected handshake as the first message")
            yield map_pb2.MapResponse(handshake=map_pb2.Handshake(sot=True))

            global_result_queue = NonBlockingIterator()

            # reader task to process the input task and invoke the required tasks
            producer = asyncio.create_task(
                self._process_inputs(request_iterator, global_result_queue)
            )

            # keep reading on result queue and send messages back
            consumer = global_result_queue.read_iterator()
            async for msg in consumer:
                # If the message is an exception, we raise the exception
                if isinstance(msg, BaseException):
                    err_msg = f"{ERR_UDF_EXCEPTION_STRING}: {repr(msg)}"
                    _LOGGER.critical(err_msg, exc_info=True)
                    update_context_err(context, msg, err_msg)
                    self._error = msg
                    if self._shutdown_event is not None:
                        self._shutdown_event.set()
                    return
                # Send window response back to the client
                else:
                    yield msg
            # wait for the producer task to complete
            await producer
        except GeneratorExit:
            # The client closed the response stream before reading every response, so
            # gRPC called .aclose() on this generator and GeneratorExit was thrown at
            # the yield. That is stream lifecycle, not a UDF error: return without
            # setting the shutdown event, as the reducer and reduce streamer do.
            return
        except asyncio.CancelledError:
            # Task cancelled during shutdown (e.g. SIGTERM) — not a UDF fault.
            _LOGGER.info("Server shutting down, cancelling RPC.")
            if self._shutdown_event is not None:
                self._shutdown_event.set()
            return

        except BaseException as e:
            err_msg = f"{ERR_UDF_EXCEPTION_STRING}: {repr(e)}"
            _LOGGER.critical(err_msg, exc_info=True)
            update_context_err(context, e, err_msg)
            self._error = e
            if self._shutdown_event is not None:
                self._shutdown_event.set()
            return

    async def _process_inputs(
        self,
        request_iterator: AsyncIterator[map_pb2.MapRequest],
        result_queue: NonBlockingIterator,
    ):
        """
        Utility function for processing incoming MapRequests
        """
        try:
            # for each incoming request, create a background task to execute the
            # UDF code
            async for req in request_iterator:
                msg_task = asyncio.create_task(self._invoke_map(req, result_queue))
                # save a reference to a set to store active tasks
                self.background_tasks.add(msg_task)
                msg_task.add_done_callback(self.background_tasks.discard)

            # Wait for all tasks to complete concurrently
            await asyncio.gather(*self.background_tasks)

            # send an EOF to result queue to indicate that all tasks have completed
            await result_queue.put(STREAM_EOF)

        except BaseException as e:
            _LOGGER.critical("MapFn Error, re-raising the error", exc_info=True)
            # Surface the error to the consumer; MapFn will handle and exit
            await result_queue.put(e)

    async def _invoke_map(self, req: map_pb2.MapRequest, result_queue: NonBlockingIterator):
        """
        Invokes the user defined function.
        """
        user_metadata, system_metadata = _user_and_system_metadata_from_proto(req.request.metadata)
        try:
            datum = Datum(
                keys=list(req.request.keys),
                value=req.request.value,
                event_time=req.request.event_time.ToDatetime(),
                watermark=req.request.watermark.ToDatetime(),
                headers=dict(req.request.headers),
                user_metadata=user_metadata,
                system_metadata=system_metadata,
            )
            msgs: Messages[Message] = await self.__map_handler(list(req.request.keys), datum)
            datums = []
            for msg in msgs:
                datums.append(
                    map_pb2.MapResponse.Result(
                        keys=msg.keys,
                        value=msg.value,
                        tags=msg.tags,
                        metadata=msg.user_metadata._to_proto(),
                        nack_options=_nack_options_to_proto(msg.nack_options),
                    )
                )
            await result_queue.put(map_pb2.MapResponse(results=datums, id=req.id))
        except BaseException as err:
            _LOGGER.critical("MapFn handler error", exc_info=True)
            await result_queue.put(err)

    async def IsReady(
        self, request: _empty_pb2.Empty, context: NumaflowServicerContext
    ) -> map_pb2.ReadyResponse:
        """
        IsReady is the heartbeat endpoint for gRPC.
        The pascal case function name comes from the proto map_pb2_grpc.py file.
        """
        return map_pb2.ReadyResponse(ready=True)
