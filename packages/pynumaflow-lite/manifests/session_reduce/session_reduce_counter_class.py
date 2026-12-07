import asyncio
from collections.abc import AsyncIterator

from pynumaflow_lite.session_reducer import Datum, Message, SessionReduceAsyncServer, SessionReducer


class SessionReduceCounter(SessionReducer):
    """Count the messages of a session. Merged sessions add their counts."""

    def __init__(self, initial: int = 0) -> None:
        self.counter = initial

    async def session_reduce(self, keys: list[str], datums: AsyncIterator[Datum]) -> AsyncIterator[Message]:
        # Read the count only after the stream ends: merge_accumulator can run
        # after this method starts, but always before the first datum arrives.
        async for _ in datums:
            self.counter += 1
        yield Message(str(self.counter).encode(), keys=keys)

    async def accumulator(self) -> bytes:
        # Called when this session is merged into another one.
        return str(self.counter).encode()

    async def merge_accumulator(self, accumulator: bytes) -> None:
        # Called on the new, merged session with the accumulator of each
        # session that was merged into it.
        self.counter += int(accumulator)


async def main() -> None:
    # SessionReduceAsyncServer needs a factory: a callable that takes no arguments
    # and returns a new SessionReducer. The server calls it for every keyed
    # session window, so each session starts with its own state. Pass
    # functools.partial(SessionReduceCounter, initial=...) to bind arguments.
    # `serve` returns when SIGINT or SIGTERM arrives.
    await SessionReduceAsyncServer(SessionReduceCounter).serve()


if __name__ == "__main__":
    asyncio.run(main())
