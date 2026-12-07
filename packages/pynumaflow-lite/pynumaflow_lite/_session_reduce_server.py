from __future__ import annotations

from collections.abc import Callable

from ._async_server import _AsyncServer
from ._session_reduce_dtypes import SessionReducer
from .pynumaflow_lite import session_reducer as _session_reducer


class SessionReduceAsyncServer(_AsyncServer):
    """Session reduce server.

    `handler` is a zero-argument factory that returns a `SessionReducer`, such
    as a `SessionReducer` subclass or `functools.partial(MyReducer, x=1)`. The
    server calls it once for each keyed session window, so each session gets
    its own state.
    """

    _name = "session reduce"

    def __init__(
        self,
        handler: Callable[[], SessionReducer],
        *,
        sock_file: str | None = None,
        server_info_file: str | None = None,
        install_signal_handlers: bool = True,
    ) -> None:
        if isinstance(handler, SessionReducer):
            raise TypeError(
                "pass the SessionReducer class or a factory, not an instance: "
                "the server creates a new instance for each session window"
            )
        if not callable(handler):
            raise TypeError(f"session reduce handler must be a SessionReducer factory, got {type(handler).__name__}")
        super().__init__(
            _session_reducer._SessionReduceAsyncServer(sock_file, server_info_file),
            handler,
            install_signal_handlers=install_signal_handlers,
        )
