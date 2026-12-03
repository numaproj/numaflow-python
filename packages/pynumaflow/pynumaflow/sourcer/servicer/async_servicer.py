import asyncio
from collections.abc import AsyncIterator

from google.protobuf import timestamp_pb2 as _timestamp_pb2
from google.protobuf import empty_pb2 as _empty_pb2
from pynumaflow.shared.asynciter import NonBlockingIterator

from pynumaflow.shared.server import update_context_err
from pynumaflow.sourcer import (
    ReadRequest,
    Offset,
    NackRequest,
    NackOffset,
    AckRequest,
    SourceCallable,
)
from pynumaflow.proto.sourcer import source_pb2
from pynumaflow.proto.sourcer import source_pb2_grpc
from pynumaflow.sourcer._dtypes import Message
from pynumaflow.types import NumaflowServicerContext
from pynumaflow._constants import _LOGGER, STREAM_EOF, ERR_UDF_EXCEPTION_STRING
from pynumaflow._nack import _nack_options_from_proto


def _create_read_handshake_response():
    """Create a handshake response for the Read function."""
    return source_pb2.ReadResponse(
        status=source_pb2.ReadResponse.Status(
            eot=False, code=source_pb2.ReadResponse.Status.SUCCESS
        ),
        handshake=source_pb2.Handshake(sot=True),
    )


def _create_ack_handshake_response():
    """Create a handshake response for the Ack function."""
    return source_pb2.AckResponse(
        result=source_pb2.AckResponse.Result(success=_empty_pb2.Empty()),
        handshake=source_pb2.Handshake(sot=True),
    )


def _create_read_response(response: Message):
    """Create a read response from the handler result."""
    event_time_timestamp = _timestamp_pb2.Timestamp()
    event_time_timestamp.FromDatetime(dt=response.event_time)
    result = source_pb2.ReadResponse.Result(
        payload=response.payload,
        keys=response.keys,
        offset=response.offset.as_dict,
        event_time=event_time_timestamp,
        headers=response.headers,
        metadata=response.user_metadata._to_proto(),
    )
    status = source_pb2.ReadResponse.Status(eot=False, code=source_pb2.ReadResponse.Status.SUCCESS)
    return source_pb2.ReadResponse(result=result, status=status)


def _create_eot_response():
    """Create an end-of-transmission response."""
    status = source_pb2.ReadResponse.Status(eot=True, code=source_pb2.ReadResponse.Status.SUCCESS)
    return source_pb2.ReadResponse(status=status)


def _create_ack_response():
    """Create an acknowledgement response."""
    return source_pb2.AckResponse(result=source_pb2.AckResponse.Result(success=_empty_pb2.Empty()))


class AsyncSourceServicer(source_pb2_grpc.SourceServicer):
    """
    This class is used to create a new grpc Source servicer instance.
    It implements the SourceServicer interface from the proto source.proto file.
    Provides the functionality for the required rpc methods.
    """

    def __init__(self, source_handler: SourceCallable):
        self.background_tasks = set()
        self.source_handler = source_handler
        self.__initialize_handlers()
        self.cleanup_coroutines = []
        self._shutdown_event: asyncio.Event | None = None
        self._error: BaseException | None = None

    def set_shutdown_event(self, event: asyncio.Event):
        """Wire up the shutdown event created by the server's aexec() coroutine."""
        self._shutdown_event = event

    def __initialize_handlers(self):
        """Initialize handler methods from the provided source handler."""
        self.__source_read_handler = self.source_handler.read_handler
        self.__source_ack_handler = self.source_handler.ack_handler
        self.__source_nack_handler = self.source_handler.nack_handler
        self.__source_pending_handler = self.source_handler.pending_handler
        self.__source_active_partitions_handler = self.source_handler.active_partitions_handler
        self.__source_total_partitions_handler = self.source_handler.total_partitions_handler

    async def ReadFn(
        self,
        request_iterator: AsyncIterator[source_pb2.ReadRequest],
        context: NumaflowServicerContext,
    ) -> AsyncIterator[source_pb2.ReadResponse]:
        """
        Handles the Read function, processing incoming requests and sending responses.
        """
        try:
            # The first message to be received should be a valid handshake
            req = await request_iterator.__anext__()
            # check if it is a valid handshake req
            if not (req.handshake and req.handshake.sot):
                raise Exception("ReadFn: expected handshake message")
            yield _create_read_handshake_response()

            # process the incoming read requests on the stream
            async for req in request_iterator:
                # create an iterator to be provided to the user function where the responses will
                # be streamed
                niter: NonBlockingIterator[Message | Exception] = NonBlockingIterator()
                riter = niter.read_iterator()
                task = asyncio.create_task(self.__invoke_read(req, niter))
                # Save a reference to the result of this function, to avoid a
                # task disappearing mid-execution.
                self.background_tasks.add(task)
                task.add_done_callback(self.clean_background)

                async for resp in riter:
                    if isinstance(resp, BaseException):
                        err_msg = f"{ERR_UDF_EXCEPTION_STRING}: {repr(resp)}"
                        _LOGGER.critical(err_msg, exc_info=True)
                        update_context_err(context, resp, err_msg)
                        self._error = resp
                        if self._shutdown_event is not None:
                            self._shutdown_event.set()
                        return

                    yield _create_read_response(resp)

                # ensure that the task has completed
                await task
                # send an eot to signal all messages have been processed.
                yield _create_eot_response()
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

        except BaseException as err:
            _LOGGER.critical("User-Defined Source ReadFn error", exc_info=True)
            err_msg = f"{ERR_UDF_EXCEPTION_STRING}: {repr(err)}"
            update_context_err(context, err, err_msg)
            self._error = err
            if self._shutdown_event is not None:
                self._shutdown_event.set()
            return

    async def __invoke_read(
        self, req: source_pb2.ReadRequest, niter: NonBlockingIterator[Message | Exception]
    ):
        """Invoke the read handler and manage the iterator."""
        try:
            await self.__source_read_handler(
                ReadRequest(
                    num_records=req.request.num_records, timeout_in_ms=req.request.timeout_in_ms
                ),
                niter,
            )
            # Put an EOF to the iterator to indicate that we have completed the processing the
            # requests from the user handler
            await niter.put(STREAM_EOF)
        except BaseException as err:
            _LOGGER.critical("User-Defined Source ReadFn error", exc_info=True)
            await niter.put(err)

    async def AckFn(
        self,
        request_iterator: AsyncIterator[source_pb2.AckRequest],
        context: NumaflowServicerContext,
    ) -> AsyncIterator[source_pb2.AckResponse]:
        """
        Handles the Ack function for user-defined source.
        """
        try:
            # The first message to be received should be a valid handshake
            req = await request_iterator.__anext__()
            # check if it is a valid handshake req
            if not (req.handshake and req.handshake.sot):
                raise Exception("AckFn: expected handshake message")
            yield _create_ack_handshake_response()

            # process the incoming Ack requests
            async for req in request_iterator:
                # proto repeated field(offsets) is of
                # type google._upb._message.RepeatedScalarContainer
                # we need to explicitly convert it to list
                offsets = [
                    Offset(offset.offset, offset.partition_id) for offset in req.request.offsets
                ]
                await self.__source_ack_handler(AckRequest(offsets=offsets))
                yield _create_ack_response()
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

        except BaseException as err:
            _LOGGER.critical("User-Defined Source AckFn error", exc_info=True)
            err_msg = f"{ERR_UDF_EXCEPTION_STRING}: {repr(err)}"
            update_context_err(context, err, err_msg)
            self._error = err
            if self._shutdown_event is not None:
                self._shutdown_event.set()
            return

    async def NackFn(
        self,
        request: source_pb2.NackRequest,
        context: NumaflowServicerContext,
    ) -> source_pb2.NackResponse:
        """
        Handles the Nack function for user-defined source.
        """
        try:
            # request.request is a repeated list of sub-requests. Each sub-request
            # carries a single set of nack options that applies to its offsets,
            # giving a 1:1 offset-to-options mapping once flattened.
            nack_offsets = []
            for req in request.request:
                opts = (
                    _nack_options_from_proto(req.nack_options)
                    if req.HasField("nack_options")
                    else None
                )
                for offset in req.offsets:
                    nack_offsets.append(
                        NackOffset(
                            offset=Offset(offset.offset, offset.partition_id),
                            nack_options=opts,
                        )
                    )
            await self.__source_nack_handler(NackRequest(nack_offsets=nack_offsets))
        except asyncio.CancelledError:
            # Task cancelled during shutdown (e.g. SIGTERM) — not a UDF fault.
            _LOGGER.info("Server shutting down, cancelling RPC.")
            if self._shutdown_event is not None:
                self._shutdown_event.set()
            return

        except BaseException as err:
            _LOGGER.critical("User-Defined Source NackFn error", exc_info=True)
            err_msg = f"{ERR_UDF_EXCEPTION_STRING}: {repr(err)}"
            update_context_err(context, err, err_msg)
            self._error = err
            if self._shutdown_event is not None:
                self._shutdown_event.set()
            return
        return source_pb2.NackResponse(
            result=source_pb2.NackResponse.Result(success=_empty_pb2.Empty())
        )

    async def IsReady(
        self, request: _empty_pb2.Empty, context: NumaflowServicerContext
    ) -> source_pb2.ReadyResponse:
        """
        IsReady is the heartbeat endpoint for gRPC.
        The pascal case function name comes from the proto source_pb2_grpc.py file.
        """
        return source_pb2.ReadyResponse(ready=True)

    async def PendingFn(
        self, request: _empty_pb2.Empty, context: NumaflowServicerContext
    ) -> source_pb2.PendingResponse:
        """
        PendingFn returns the number of pending records
        at the user defined source.
        """
        try:
            count = await self.__source_pending_handler()
        except asyncio.CancelledError:
            # Task cancelled during shutdown (e.g. SIGTERM) — not a UDF fault.
            _LOGGER.info("Server shutting down, cancelling RPC.")
            if self._shutdown_event is not None:
                self._shutdown_event.set()
            return source_pb2.PendingResponse(result=source_pb2.PendingResponse.Result(count=0))

        except BaseException as err:
            _LOGGER.critical("PendingFn Error", exc_info=True)
            err_msg = f"{ERR_UDF_EXCEPTION_STRING}: {repr(err)}"
            update_context_err(context, err, err_msg)
            self._error = err
            if self._shutdown_event is not None:
                self._shutdown_event.set()
            return source_pb2.PendingResponse(result=source_pb2.PendingResponse.Result(count=0))
        resp = source_pb2.PendingResponse.Result(count=count.count)
        return source_pb2.PendingResponse(result=resp)

    async def PartitionsFn(
        self, request: _empty_pb2.Empty, context: NumaflowServicerContext
    ) -> source_pb2.PartitionsResponse:
        """
        PartitionsFn returns the active partitions and total partitions of the user defined source.
        """
        try:
            partitions = await self.__source_active_partitions_handler()
            total_partitions = await self.__source_total_partitions_handler()
        except asyncio.CancelledError:
            # Task cancelled during shutdown (e.g. SIGTERM) — not a UDF fault.
            _LOGGER.info("Server shutting down, cancelling RPC.")
            if self._shutdown_event is not None:
                self._shutdown_event.set()
            return source_pb2.PartitionsResponse(
                result=source_pb2.PartitionsResponse.Result(partitions=[])
            )

        except BaseException as err:
            _LOGGER.critical("PartitionsFn Error", exc_info=True)
            err_msg = f"{ERR_UDF_EXCEPTION_STRING}: {repr(err)}"
            update_context_err(context, err, err_msg)
            self._error = err
            if self._shutdown_event is not None:
                self._shutdown_event.set()
            return source_pb2.PartitionsResponse(
                result=source_pb2.PartitionsResponse.Result(partitions=[])
            )
        result = source_pb2.PartitionsResponse.Result(
            partitions=partitions.partitions, total_partitions=total_partitions
        )
        return source_pb2.PartitionsResponse(result=result)

    def clean_background(self, task):
        """
        Remove the task from the background tasks collection
        """
        self.background_tasks.remove(task)
