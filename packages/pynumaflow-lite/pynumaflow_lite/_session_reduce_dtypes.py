from abc import ABCMeta, abstractmethod
from collections.abc import AsyncIterator

from pynumaflow_lite.session_reducer import Datum, Message


class SessionReducer(metaclass=ABCMeta):
    """
    Interface for session reduce handlers. The server creates a new instance
    for each keyed session window, so the instance holds the state of one
    session.

    When the platform merges sessions, it calls `accumulator()` on each
    session that is merged away, creates a new instance for the merged
    session, and passes each accumulator to its `merge_accumulator()`.
    """

    @abstractmethod
    async def session_reduce(self, keys: list[str], datums: AsyncIterator[Datum]) -> AsyncIterator[Message]:
        """
        Consume `datums` and yield the messages for this session.

        The server calls this method once per session, as soon as it creates
        the session. Each datum of the session arrives through `datums`, and
        `datums` ends when the session closes.

        Keep the state of the session on `self`, and read it for your output
        only after the `async for` loop over `datums`. When sessions merge, the
        server creates the merged session and starts this method, and that can
        be before `merge_accumulator()` runs. Every `merge_accumulator()` call
        finishes before the first datum arrives, so code inside and after the
        loop sees the merged state, but code before the loop may not.

        When this session is merged into another one, `datums` ends, and the
        platform discards the messages that this method yields afterwards.

        Example:
            async def session_reduce(self, keys, datums):
                async for _ in datums:
                    self.count += 1
                yield Message(str(self.count).encode(), keys=keys)

        Do not copy the state into a variable before the loop. In the code
        below, `total = self.count` can run before `merge_accumulator()`, so
        `total` starts at 0 and the loop overwrites the merged count. If a
        session with 5 datums and one with 7 datums merge, and one more datum
        arrives, this emits 1 instead of 13, but only sometimes:

            async def session_reduce(self, keys, datums):
                total = self.count  # can run before merge_accumulator()
                async for _ in datums:
                    total += 1
                    self.count = total  # overwrites the merged count
                yield Message(str(total).encode(), keys=keys)
        """
        raise NotImplementedError
        yield  # makes this an async generator, so overrides that yield type-check

    @abstractmethod
    async def accumulator(self) -> bytes:
        """
        Return the state of this session as bytes. The platform calls this
        when this session is merged into another one, while `session_reduce`
        still runs. Datums that were sent to this session but that
        `session_reduce` has not consumed yet are not part of the state.
        """

    @abstractmethod
    async def merge_accumulator(self, accumulator: bytes) -> None:
        """
        Merge the state of another session, as returned by its
        `accumulator()`, into this session.
        """
