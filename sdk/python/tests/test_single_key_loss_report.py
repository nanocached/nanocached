import asyncio
import unittest
from collections.abc import Awaitable, Callable

from mock_servers import MockDiscovery
from nanocached import ConnectFailedError, ConnectionLostError, NanocachedClient

WRITES: dict[str, Callable[[NanocachedClient], Awaitable[object]]] = {
    "set": lambda client: client.set("k", "v"),
    "delete": lambda client: client.delete("k"),
    "touch": lambda client: client.touch("k", 30),
    "get_and_touch": lambda client: client.get_and_touch("k", 30),
}


class NodeGoneAfterOneRequest:
    async def start(self) -> "NodeGoneAfterOneRequest":
        self.requests = 0
        self._server = await asyncio.start_server(self._serve, "127.0.0.1", 0)
        self.port = self._server.sockets[0].getsockname()[1]
        return self

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            handshake = await reader.readuntil(b"\n")
            await reader.readexactly(int(handshake.split()[1]))
            writer.write(b"On\n")
            await reader.readuntil(b"\n")
            self.requests += 1
        except asyncio.IncompleteReadError:
            pass
        finally:
            self.stop_listening()
            writer.close()

    def stop_listening(self) -> None:
        self._server.close()


class SingleKeyLossReportTest(unittest.IsolatedAsyncioTestCase):
    async def connect(self) -> tuple[NodeGoneAfterOneRequest, NanocachedClient]:
        node = await NodeGoneAfterOneRequest().start()
        self.addCleanup(node.stop_listening)
        discovery = await MockDiscovery([("n1", f"127.0.0.1:{node.port}")]).start()
        self.addAsyncCleanup(discovery.close)
        client = await NanocachedClient.connect(
            [("127.0.0.1", discovery.port)], disable_reconnect_cooldown=True
        )
        self.addAsyncCleanup(client.close)
        return node, client

    async def test_a_write_the_node_received_is_reported_as_maybe_applied(self) -> None:
        for name, write in WRITES.items():
            with self.subTest(name):
                node, client = await self.connect()
                with self.assertRaises(ConnectionLostError):
                    await write(client)
                self.assertEqual(node.requests, 1)

    async def test_a_write_that_reached_no_node_is_reported_as_never_sent(self) -> None:
        for name, write in WRITES.items():
            with self.subTest(name):
                node, client = await self.connect()
                with self.assertRaises(ConnectionLostError):
                    await client.incr("counter")
                self.assertEqual(node.requests, 1)
                with self.assertRaises(ConnectFailedError):
                    await write(client)
                self.assertEqual(node.requests, 1)


if __name__ == "__main__":
    unittest.main()
