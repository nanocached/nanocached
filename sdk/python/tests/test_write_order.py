import asyncio
import unittest
from unittest import mock

from mock_servers import MockNode
from nanocached import (
    ConnectFailedError,
    ConnectionLostError,
    NanocachedClient,
    WrongNodeError,
)
from nanocached import _connection as connection_module
from nanocached._connection import _NotAdmittedError
from nanocached._write_order import WriteOrder

SENT, HELD, DROPPED = "sent", "held", "dropped"


def new_order():
    return WriteOrder(set(), lambda _error: True)


def state_of(call):
    ready, blocked, wait = call.sort_follow_up([b"k"], [0])
    state = SENT if ready else HELD if blocked else DROPPED
    return state, wait, call.admits("node", [b"k"])()


class WriteOrderTests(unittest.IsolatedAsyncioTestCase):
    async def test_a_follow_up_is_held_or_dropped_by_what_later_calls_did(self):
        def begin(namespace, key, writes=True):
            return lambda order: order.begin(namespace, [key], writes)

        write = begin(b"", b"k")
        for name, begin_later, begins_first, during, wrote, after in [
            ("write", write, False, HELD, True, DROPPED),
            ("write that wrote nothing", write, False, HELD, False, SENT),
            ("write begun before the earlier was answered", write, True, SENT, True, SENT),
            ("touch that keeps the key", begin(b"", b"k", False), False, SENT, True, SENT),
            ("other key", begin(b"", b"x"), False, SENT, True, SENT),
            ("same key of another namespace", begin(b"ns", b"k"), False, SENT, True, SENT),
            ("clear", lambda o: o.begin_clear(b""), False, HELD, True, DROPPED),
            ("clear all", lambda o: o.begin_clear(None), False, HELD, True, DROPPED),
            ("clear of another namespace", lambda o: o.begin_clear(b"ns"), False, SENT, True, SENT),
        ]:
            with self.subTest(name):
                order = new_order()
                earlier = write(order)
                if begins_first:
                    later = begin_later(order)
                    earlier.settle(True)
                else:
                    earlier.settle(True)
                    later = begin_later(order)
                state, wait, admitted = state_of(earlier)
                self.assertEqual((state, admitted), (during, during == SENT))
                later.settle(wrote)
                if wait is not None:
                    await asyncio.wait_for(wait.wait(), 1)
                state, _, admitted = state_of(earlier)
                self.assertEqual((state, admitted), (after, after == SENT))
                later.end()
                earlier.end()
                self.assertEqual(len(order), 0)

    async def test_a_background_leg_that_ends_first_does_not_decide_its_call(self):
        order = new_order()
        earlier = order.begin(b"", [b"k"], True)
        earlier.settle(True)
        later = order.begin(b"", [b"k"], True)
        leg = asyncio.ensure_future(asyncio.sleep(0))
        later.detach(leg)
        await leg
        await asyncio.sleep(0)
        self.assertEqual(state_of(earlier)[0], HELD)
        later.settle(False)
        self.assertEqual(state_of(earlier)[0], SENT)
        later.end()
        earlier.end()
        self.assertEqual(len(order), 0)

    async def test_a_background_leg_keeps_its_key_tracked_until_it_ends(self):
        order = new_order()
        call = order.begin(b"", [b"k"], True)
        release = asyncio.Event()
        leg = asyncio.ensure_future(release.wait())
        call.detach(leg)
        call.end()
        self.assertEqual(len(order), 1)
        release.set()
        await leg
        await asyncio.sleep(0)
        self.assertEqual(len(order), 0)


class FollowUpRequestTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.node = await MockNode().start()
        self.addAsyncCleanup(self.node.close)
        host, port = self.node.address.rsplit(":", 1)
        self.client = await NanocachedClient.connect(
            [(host, int(port))], fire_and_forget_replicas=True
        )
        self.addAsyncCleanup(self.close_client)

    async def close_client(self):
        if not self.client.closed:
            await asyncio.wait_for(self.client.close(), 5)

    async def test_a_request_that_is_not_admitted_is_not_sent_and_leaves_the_connection_open(self):
        connection = await self.client._single_connection()
        with self.assertRaises(_NotAdmittedError):
            await connection.set(b"k", b"old", 0, admit=lambda: False)
        await asyncio.wait_for(connection.set(b"k", b"new", 0), 5)
        self.assertFalse(connection.closed)
        self.assertEqual((self.node.set_count, self.node.store[b"k"]), (1, b"new"))

    async def test_a_held_follow_up_ends_at_the_request_timeout_or_at_close(self):
        async def send(only, admit):
            self.fail("the follow-up was sent")

        for name, seconds, failures in [("timeout", 0.05, 1), ("close", 30, 0)]:
            with (
                self.subTest(name),
                mock.patch.object(connection_module, "_REQUEST_TIMEOUT", seconds),
                self.client._write_call(b"", [b"k"]) as earlier,
            ):
                earlier.settle(True)
                with self.client._write_call(b"", [b"k"]):
                    before = self.client.stats().replica_write_failures

                    async def leg(earlier=earlier):
                        await self.client._follow_up(
                            earlier, asyncio.current_task(), "node", [b"k"], send
                        )

                    follow_up = asyncio.ensure_future(leg())
                    earlier.detach(follow_up)
                    await asyncio.sleep(0)
                    if name == "close":
                        await self.close_client()
                    await asyncio.wait_for(follow_up, 5)
                    counted = self.client.stats().replica_write_failures - before
                    self.assertEqual(counted, failures)

    async def test_a_call_that_ends_unexpectedly_or_may_have_been_applied_counts_as_written(self):
        lost, unsent = ConnectionLostError("lost"), ConnectFailedError("unsent")
        for name, errors, raised, after in [
            ("never sent", [unsent, unsent], ConnectFailedError, SENT),
            ("wrong node", [WrongNodeError(), WrongNodeError()], WrongNodeError, SENT),
            ("reply lost", [lost, lost], ConnectionLostError, DROPPED),
            ("reply lost, then never sent", [lost, unsent], ConnectionLostError, DROPPED),
            ("reply lost, then wrong node", [lost, WrongNodeError()], WrongNodeError, DROPPED),
            ("cancelled", [asyncio.CancelledError()], asyncio.CancelledError, DROPPED),
            ("programming error", [TypeError()], TypeError, DROPPED),
        ]:
            with self.subTest(name), self.client._write_call(b"", [b"k"]) as earlier:
                earlier.settle(True)
                with (
                    self.assertRaises(raised),
                    mock.patch.object(self.client, "_ring", object()),
                    mock.patch.object(self.client, "_maybe_refresh", mock.AsyncMock()),
                    self.client._write_call(b"", [b"k"]) as call,
                ):
                    await self.client._with_wrong_node_retry(
                        mock.AsyncMock(side_effect=errors), call=call
                    )
                self.assertEqual(state_of(earlier)[0], after)
        self.assertEqual(len(self.client._write_order), 0)


if __name__ == "__main__":
    unittest.main()
