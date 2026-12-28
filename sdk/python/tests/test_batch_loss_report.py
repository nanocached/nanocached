import unittest
from collections.abc import Awaitable, Callable

from mock_servers import MockDiscovery, MockNode
from nanocached import (
    ConnectFailedError,
    ConnectionLostError,
    NanocachedClient,
    PartialConnectionLostError,
    PartialSetConnectionLostError,
)
from nanocached._hashring import HashRing
from test_single_key_loss_report import NodeGoneAfterOneRequest

Batch = Callable[[NanocachedClient, list[str]], Awaitable[object]]

BATCHES: dict[str, Batch] = {
    "set_many": lambda client, keys: client.set_many(dict.fromkeys(keys, "v")),
    "touch_many": lambda client, keys: client.touch_many(keys, 30),
    "get_many_and_touch": lambda client, keys: client.get_many_and_touch(keys, 30),
}

PARTIAL_ERRORS = (PartialSetConnectionLostError, PartialConnectionLostError)


def reported_failure(error: BaseException) -> BaseException | None:
    return error.__cause__ if isinstance(error, PARTIAL_ERRORS) else error


class BatchLossReportTest(unittest.IsolatedAsyncioTestCase):
    async def connect(self, nodes: list[tuple[str, int]]) -> NanocachedClient:
        discovery = await MockDiscovery(
            [(name, f"127.0.0.1:{port}") for name, port in nodes]
        ).start()
        self.addAsyncCleanup(discovery.close)
        client = await NanocachedClient.connect(
            [("127.0.0.1", discovery.port)], disable_reconnect_cooldown=True
        )
        self.addAsyncCleanup(client.close)
        return client

    async def node_gone_after_one_request(self) -> NodeGoneAfterOneRequest:
        node = await NodeGoneAfterOneRequest().start()
        self.addCleanup(node.stop_listening)
        return node

    async def failure_of(
        self, batch: Batch, client: NanocachedClient, keys: list[str]
    ) -> ConnectionError:
        with self.assertRaises(ConnectionError) as raised:
            await batch(client, keys)
        return raised.exception

    async def test_a_batch_the_node_received_is_reported_as_maybe_applied(self) -> None:
        for name, batch in BATCHES.items():
            with self.subTest(name):
                node = await self.node_gone_after_one_request()
                client = await self.connect([("n1", node.port)])
                error = await self.failure_of(batch, client, ["k"])
                self.assertIsInstance(reported_failure(error), ConnectionLostError)
                self.assertEqual(node.requests, 1)

    async def test_a_batch_that_reached_no_node_is_reported_as_never_sent(self) -> None:
        for name, batch in BATCHES.items():
            with self.subTest(name):
                node = await self.node_gone_after_one_request()
                client = await self.connect([("n1", node.port)])
                with self.assertRaises(ConnectionLostError):
                    await client.incr("counter")
                error = await self.failure_of(batch, client, ["k"])
                self.assertIsInstance(reported_failure(error), ConnectFailedError)
                self.assertEqual(node.requests, 1)

    async def test_a_lost_reply_the_resend_made_up_for_is_not_reported(self) -> None:
        ring = HashRing(["answers-the-resend", "gone"])
        candidates = [f"k{number}" for number in range(64)]
        resent = next(
            key for key in candidates if ring.owners(key.encode(), 1) == ["answers-the-resend"]
        )
        unsent = next(key for key in candidates if ring.owners(key.encode(), 1) == ["gone"])
        for name, batch in BATCHES.items():
            with self.subTest(name):
                answering = await MockNode().start()
                self.addAsyncCleanup(answering.close)
                gone = await self.node_gone_after_one_request()
                client = await self.connect(
                    [("answers-the-resend", answering.port), ("gone", gone.port)]
                )
                with self.assertRaises(ConnectionLostError):
                    await client.incr(unsent)
                answering.fail_multi_set_after(0)
                answering.fail_multi_touch_after(0)
                error = await self.failure_of(batch, client, [resent, unsent])
                self.assertIsInstance(reported_failure(error), ConnectFailedError)
                self.assertEqual(gone.requests, 1)
                if isinstance(error, PartialSetConnectionLostError):
                    self.assertEqual(error.partial_keys, {resent})


if __name__ == "__main__":
    unittest.main()
