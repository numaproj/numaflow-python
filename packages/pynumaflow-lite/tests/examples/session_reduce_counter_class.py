import asyncio
from collections.abc import AsyncIterator

from pynumaflow_lite.session_reducer import Datum, Message, SessionReduceAsyncServer, SessionReducer


class SessionReduceCounter(SessionReducer):
    """Count the messages of a session. Merged sessions add their counts."""

    def __init__(self, initial: int = 0) -> None:
        self.counter = initial

    async def session_reduce(self, keys: list[str], datums: AsyncIterator[Datum]) -> AsyncIterator[Message]:
        async for _ in datums:
            self.counter += 1
        yield Message(str(self.counter).encode(), keys=keys)

    async def accumulator(self) -> bytes:
        return str(self.counter).encode()

    async def merge_accumulator(self, accumulator: bytes) -> None:
        self.counter += int(accumulator)


async def main() -> None:
    await SessionReduceAsyncServer(
        SessionReduceCounter,
        sock_file="/tmp/var/run/numaflow/sessionreduce.sock",
        server_info_file="/tmp/var/run/numaflow/sessionreducer-server-info",
    ).serve()


if __name__ == "__main__":
    asyncio.run(main())
