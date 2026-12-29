import asyncio
import unittest

from mock_servers import MockDiscovery, MockNode
from nanocached import ConnectionLostError, NanocachedClient
from nanocached import _connection as connection_module
from nanocached._client import _FORCED_REFRESH_MIN_INTERVAL, _READ_REPAIR_TTL
from nanocached._connection import CAS_ABSENT, Connection

DEPARTING, SUCCESSOR = "node-departing", "node-successor"


async def wait_until(condition, what: str) -> None:
    for _ in range(5000):
        if condition():
            return
        await asyncio.sleep(0.001)
    raise AssertionError(f"timed out waiting for {what}")


class DepartingNode:
    def __init__(self) -> None:
        self.frames: list[bytes] = []
        self.answer = b"W\n"
        self.answer_wrong_node = asyncio.Event()
        self.closed_by_the_client = asyncio.Event()

    async def start(self) -> "DepartingNode":
        self._server = await asyncio.start_server(self._serve, "127.0.0.1", 0)
        self.address = f"127.0.0.1:{self._server.sockets[0].getsockname()[1]}"
        return self

    async def close(self) -> None:
        self.answer_wrong_node.set()
        self._server.close()
        await self._server.wait_closed()

    def frames_starting(self, command: bytes) -> int:
        return sum(frame.startswith(command) for frame in self.frames)

    async def still_open(self) -> bool:
        try:
            await asyncio.wait_for(self.closed_by_the_client.wait(), 0.1)
        except TimeoutError:
            return True
        return False

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        replies: list[asyncio.Task[None]] = []
        try:
            auth = await reader.readuntil(b"\n")
            await reader.readexactly(int(auth.split()[1]))
            writer.write(b"On\n")
            await writer.drain()
            while True:
                header = await reader.readuntil(b"\n")
                fields = header.split()
                if fields[0] == b"G":
                    await reader.readexactly(int(fields[1]))
                elif fields[0] == b"k":
                    await reader.readexactly(int(fields[1]) + int(fields[2]) + int(fields[3]))
                else:
                    await reader.readexactly(int(fields[1]) + int(fields[2]))
                self.frames.append(header)
                replies.append(asyncio.ensure_future(self._answer_when_told(writer)))
        except (asyncio.IncompleteReadError, ConnectionError):
            self.closed_by_the_client.set()
        finally:
            for reply in replies:
                reply.cancel()
            writer.close()

    async def _answer_when_told(self, writer: asyncio.StreamWriter) -> None:
        await self.answer_wrong_node.wait()
        writer.write(self.answer)


class NodeLeftListInFlightTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.departing = await DepartingNode().start()
        self.addAsyncCleanup(self.departing.close)
        self.successor = await MockNode().start()
        self.addAsyncCleanup(self.successor.close)
        self.successor.store[b"ctr"] = b"41"
        self.discovery = await MockDiscovery(
            [(DEPARTING, self.departing.address)], replication=1
        ).start()
        self.addAsyncCleanup(self.discovery.close)
        self.client = await NanocachedClient.connect([("127.0.0.1", self.discovery.port)])
        self.addAsyncCleanup(self.close_client)
        await asyncio.sleep(_FORCED_REFRESH_MIN_INTERVAL + 0.05)

    async def close_client(self) -> None:
        if not self.client._closed:
            await asyncio.wait_for(self.client.close(), 5)

    async def refresh_onto_the_successor(self) -> None:
        self.discovery.nodes = [(SUCCESSOR, self.successor.address)]
        await self.client._maybe_refresh(force=True)

    async def incr_reaching_the_departing_node(self) -> asyncio.Future:
        incr = asyncio.ensure_future(self.client.incr("ctr"))
        await wait_until(
            lambda: self.departing.frames_starting(b"i ") == 1,
            "the incr to reach the departing node",
        )
        return incr

    async def get_reaching_the_departing_node(self) -> asyncio.Future:
        get = asyncio.ensure_future(self.client.get("other"))
        await wait_until(
            lambda: self.departing.frames_starting(b"G ") == 1,
            "the get to reach the departing node",
        )
        return get

    async def test_an_incr_in_flight_reads_the_w_and_runs_on_the_new_owner(self):
        incr = await self.incr_reaching_the_departing_node()
        await self.refresh_onto_the_successor()
        self.assertTrue(
            await self.departing.still_open(),
            "the refresh closed the connection while the incr was waiting for its reply",
        )
        self.departing.answer_wrong_node.set()

        self.assertEqual(await asyncio.wait_for(incr, 5), 42)
        self.assertEqual(self.departing.frames_starting(b"i "), 1)
        self.assertEqual(self.successor.incr_count, 1)
        await asyncio.wait_for(self.departing.closed_by_the_client.wait(), 5)

    async def test_a_get_ahead_of_an_incr_is_rerouted_at_once_and_the_incr_still_reads_its_w(self):
        get = await self.get_reaching_the_departing_node()
        incr = await self.incr_reaching_the_departing_node()
        await self.refresh_onto_the_successor()

        self.assertIsNone(await asyncio.wait_for(get, 5))
        self.assertEqual(self.successor.get_count, 1)
        self.assertFalse(incr.done(), "the incr returned before the departing node answered")
        self.departing.answer_wrong_node.set()

        self.assertEqual(await asyncio.wait_for(incr, 5), 42)
        self.assertEqual(self.successor.incr_count, 1)
        await asyncio.wait_for(self.departing.closed_by_the_client.wait(), 5)

    async def test_a_refresh_closes_the_connection_when_only_repeatable_requests_wait(self):
        get = await self.get_reaching_the_departing_node()
        await self.refresh_onto_the_successor()

        await asyncio.wait_for(self.departing.closed_by_the_client.wait(), 5)
        self.assertIsNone(await asyncio.wait_for(get, 5))

    async def test_close_ends_an_incr_still_waiting_on_a_node_that_left(self):
        incr = await self.incr_reaching_the_departing_node()
        await self.refresh_onto_the_successor()
        await asyncio.wait_for(self.client.close(), 5)

        with self.assertRaises(ConnectionLostError):
            await asyncio.wait_for(incr, 5)
        self.assertEqual(self.successor.incr_count, 0)
        await asyncio.wait_for(self.departing.closed_by_the_client.wait(), 5)

    async def test_an_incr_on_a_node_that_never_answers_ends_at_the_request_timeout(self):
        previous = connection_module._REQUEST_TIMEOUT
        connection_module._REQUEST_TIMEOUT = 0.3
        self.addCleanup(setattr, connection_module, "_REQUEST_TIMEOUT", previous)
        incr = await self.incr_reaching_the_departing_node()
        await self.refresh_onto_the_successor()

        with self.assertRaises(ConnectionLostError) as raised:
            await asyncio.wait_for(incr, 5)
        self.assertIsInstance(raised.exception.__cause__, connection_module._RequestTimedOutError)
        self.assertEqual(self.successor.incr_count, 0)
        await asyncio.wait_for(self.departing.closed_by_the_client.wait(), 5)

    async def test_an_incr_a_node_that_left_answers_with_a_result_stays_outcome_unknown(self):
        self.departing.answer = b"I 2\n42"
        incr = await self.incr_reaching_the_departing_node()
        await self.refresh_onto_the_successor()
        self.departing.answer_wrong_node.set()

        with self.assertRaises(ConnectionLostError) as raised:
            await asyncio.wait_for(incr, 5)
        self.assertIn("connection closed", str(raised.exception))
        self.assertEqual(self.successor.incr_count, 0)
        await asyncio.wait_for(self.departing.closed_by_the_client.wait(), 5)

    async def test_a_refresh_does_not_keep_the_connection_open_for_a_read_repair(self):
        reader, writer = await asyncio.open_connection(*self.departing.address.split(":"))
        writer.write(b"A 0\n")
        await reader.readexactly(3)
        connection = Connection(reader, writer)
        self.addCleanup(connection.close)
        repair = asyncio.ensure_future(
            connection.cas_set(b"k", b"v", CAS_ABSENT, _READ_REPAIR_TTL, unrepeatable=False)
        )
        await wait_until(
            lambda: self.departing.frames_starting(b"k ") == 1,
            "the repair to reach the departing node",
        )
        connection.close_after_unrepeatable_replies()

        with self.assertRaises(ConnectionError):
            await asyncio.wait_for(repair, 5)
        self.assertTrue(connection.closed, "the connection stayed open for the repair")


if __name__ == "__main__":
    unittest.main()
