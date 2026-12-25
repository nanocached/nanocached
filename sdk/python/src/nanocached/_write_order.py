from __future__ import annotations

import asyncio
from collections.abc import Callable, Sequence
from types import TracebackType
from typing import Any


class _KeyWrites:
    __slots__ = ("calls", "scoped", "undecided", "written")

    def __init__(self, scoped: tuple[bytes, bytes]) -> None:
        self.scoped = scoped
        self.calls = 0
        self.written = 0
        self.undecided: dict[TrackedWriteCall, None] = {}


class WriteOrder:
    def __init__(
        self,
        background: set[asyncio.Task[Any]],
        failed_as_written: Callable[[BaseException], bool],
    ) -> None:
        self.background = background
        self.waiting: set[asyncio.Task[Any]] = set()
        self.failed_as_written = failed_as_written
        self.last = 0
        self.keys: dict[tuple[bytes, bytes], _KeyWrites] = {}

    def __len__(self) -> int:
        return len(self.keys)

    def begin(self, namespace: bytes, keys: Sequence[bytes], writes: bool) -> TrackedWriteCall:
        return TrackedWriteCall(self, namespace, [(namespace, key) for key in keys], writes)

    def begin_clear(self, namespace: bytes | None) -> TrackedWriteCall:
        covered = [scoped for scoped in self.keys if namespace is None or scoped[0] == namespace]
        return TrackedWriteCall(self, namespace or b"", covered, True)

    def park(self, leg: asyncio.Task[Any], limit: int) -> bool:
        if leg in self.waiting:
            return True
        if len(self.waiting) >= limit:
            return False
        self.waiting.add(leg)
        self.background.discard(leg)
        return True


class WriteCall:
    primary: str | None = None
    may_have_written = False

    def __enter__(self) -> WriteCall:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        pass

    def settle(self, wrote: bool) -> None:
        pass

    def settle_keys(self, written: Callable[[list[bytes]], set[bytes]], keys: list[bytes]) -> None:
        pass


class TrackedWriteCall(WriteCall):
    settled_at = 0
    _holders = 1
    _settled_wait: asyncio.Event | None = None

    def __init__(
        self, order: WriteOrder, namespace: bytes, keys: list[tuple[bytes, bytes]], writes: bool
    ) -> None:
        self._order = order
        self._namespace = namespace
        self._writes = writes
        order.last = self.began = order.last + 1
        self._entries: list[_KeyWrites] = []
        for scoped in keys:
            entry = order.keys.get(scoped)
            if entry is None:
                entry = order.keys[scoped] = _KeyWrites(scoped)
            entry.calls += 1
            if writes:
                entry.undecided[self] = None
            self._entries.append(entry)

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        if not self.settled_at:
            self.settle(exc is None or self.may_have_written or self._order.failed_as_written(exc))
        self._release()

    def settle(self, wrote: bool) -> None:
        if self.settled_at:
            return
        self.settled_at = self._order.last
        if self._writes:
            for entry in self._entries:
                entry.undecided.pop(self, None)
                if wrote and entry.written < self.began:
                    entry.written = self.began
        if self._settled_wait is not None:
            self._settled_wait.set()

    def settle_keys(self, written: Callable[[list[bytes]], set[bytes]], keys: list[bytes]) -> None:
        if self.settled_at:
            return
        if self._writes:
            wrote = written(keys)
            for entry in self._entries:
                if entry.scoped[1] in wrote and entry.written < self.began:
                    entry.written = self.began
        self.settle(False)

    def settled_event(self) -> asyncio.Event:
        if self._settled_wait is None:
            self._settled_wait = asyncio.Event()
        return self._settled_wait

    def detach(self, leg: asyncio.Task[Any]) -> None:
        self._holders += 1
        self._order.background.add(leg)
        leg.add_done_callback(self._leg_done)

    def _leg_done(self, leg: asyncio.Task[Any]) -> None:
        self._order.background.discard(leg)
        self._order.waiting.discard(leg)
        self._release()

    def end(self) -> None:
        self.settle(True)
        self._release()

    def _release(self) -> None:
        self._holders -= 1
        if self._holders:
            return
        for entry in self._entries:
            entry.calls -= 1
            if not entry.calls:
                del self._order.keys[entry.scoped]

    def _later(self, key: bytes) -> tuple[bool, TrackedWriteCall | None]:
        entry = self._order.keys[(self._namespace, key)]
        if entry.written > self.settled_at:
            return True, None
        for other in entry.undecided:
            if other.began > self.settled_at:
                return False, other
        return False, None

    def sort_follow_up(
        self, keys: Sequence[bytes], remaining: Sequence[int]
    ) -> tuple[list[int], list[int], asyncio.Event | None]:
        ready: list[int] = []
        blocked: list[int] = []
        wait: asyncio.Event | None = None
        for index in remaining:
            written, undecided = self._later(keys[index])
            if written:
                continue
            if undecided is None:
                ready.append(index)
                continue
            blocked.append(index)
            if wait is None:
                wait = undecided.settled_event()
        return ready, blocked, wait

    def admits(self, keys: Sequence[bytes]) -> Callable[[], bool]:
        return lambda: all(self._later(key) == (False, None) for key in keys)
