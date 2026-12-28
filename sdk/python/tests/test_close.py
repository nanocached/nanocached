import asyncio
import socket
import ssl
import threading
import unittest
from collections.abc import Awaitable, Callable
from functools import partial
from pathlib import Path
from typing import Any, cast
from unittest import mock

from mock_servers import MockDiscovery, MockNode
from nanocached import AlreadyClosedError, ConnectFailedError, NanocachedClient
from nanocached._connection import Connection
from nanocached._hashring import HashRing

PRIMARY, REPLICA = "node-primary", "node-replica"
TLS_FIXTURES = Path(__file__).parents[2] / "rust" / "tests" / "fixtures"
KEYS = [
    key
    for key in (f"k{i}" for i in range(40))
    if HashRing([PRIMARY, REPLICA]).owners(key.encode(), 2)[0] == PRIMARY
][:3]


async def wait_until(condition: Callable[[], bool], what: str) -> None:
    for _ in range(3000):
        if condition():
            return
        await asyncio.sleep(0.001)
    raise AssertionError(f"timed out waiting for {what}")


class TwoNodes(unittest.IsolatedAsyncioTestCase):
    async def start(
        self, fire_and_forget_replicas: bool = False, read_hedge_after: float | None = None
    ) -> None:
        self.primary = await MockNode().start()
        self.replica = await MockNode().start()
        self.discovery = await MockDiscovery(
            [(PRIMARY, self.primary.address), (REPLICA, self.replica.address)], replication=2
        ).start()
        self.client = await NanocachedClient.connect(
            [("127.0.0.1", self.discovery.port)],
            fire_and_forget_replicas=fire_and_forget_replicas,
            read_hedge_after=read_hedge_after,
        )

    async def stop(self) -> None:
        if not self.client.closed:
            await asyncio.wait_for(self.client.close(), 5)
        await self.discovery.close()
        await self.primary.close()
        await self.replica.close()

    async def redial_the_replica_slowly(self, seconds: float) -> None:
        await self.redial_slowly(REPLICA, self.replica, seconds)

    async def redial_slowly(self, name: str, node: MockNode, seconds: float) -> None:
        node.drop_connections()
        await wait_until(
            lambda: cast(Connection, self.client._members[name].connection).closed,
            f"{name} to disconnect",
        )
        node.delay_next_auth(seconds)


class CancelledCloseTests(TwoNodes):
    async def assert_a_cancelled_close_leaves_nothing_open(self) -> None:
        started = asyncio.get_running_loop().time()
        with self.assertRaises(asyncio.TimeoutError):
            await asyncio.wait_for(self.client.close(), 0.2)
        self.assertLess(asyncio.get_running_loop().time() - started, 1)
        await wait_until(
            lambda: not self.primary._sockets and not self.replica._sockets,
            "every connection to close",
        )

    async def test_while_a_background_replica_leg_is_pending(self) -> None:
        await self.start(fire_and_forget_replicas=True)
        self.replica.delay_sets(1)
        await self.client.set(KEYS[0], "v")
        await self.assert_a_cancelled_close_leaves_nothing_open()
        await wait_until(
            lambda: self.client.stats().replica_write_failures == 1, "the leg to be counted"
        )
        await self.stop()

    async def test_while_a_redial_is_running(self) -> None:
        await self.start(fire_and_forget_replicas=True)
        await self.redial_the_replica_slowly(1.5)
        await self.client.set(KEYS[0], "v")
        await wait_until(lambda: bool(self.client._redials), "the redial")
        await self.assert_a_cancelled_close_leaves_nothing_open()
        await self.stop()

    async def test_an_operation_waiting_for_the_redial_fails_as_closed(self) -> None:
        await self.start()
        await self.redial_slowly(PRIMARY, self.primary, 1.5)
        get = asyncio.ensure_future(self.client.get(KEYS[0]))
        await wait_until(lambda: bool(self.client._redials), "the redial")
        await self.assert_a_cancelled_close_leaves_nothing_open()
        done, _ = await asyncio.wait({get}, timeout=1)
        self.assertEqual(done, {get}, "the get is still waiting")
        self.assertFalse(get.cancelled(), "the get was cancelled, which nobody asked for")
        self.assertIsInstance(get.exception(), AlreadyClosedError)
        await self.stop()

    async def test_operations_whose_redial_had_not_started_fail_as_closed(self) -> None:
        await self.start()
        await self.redial_slowly(PRIMARY, self.primary, 1.5)
        gets = [asyncio.ensure_future(self.client.get(KEYS[0])) for _ in range(2)]
        close = asyncio.ensure_future(self.client.close())
        await asyncio.sleep(0)
        with self.assertRaises(asyncio.TimeoutError):
            await asyncio.wait_for(close, 0)
        done, _ = await asyncio.wait(gets, timeout=1)
        self.assertEqual(done, set(gets), "a get is still waiting")
        for get in gets:
            self.assertFalse(get.cancelled(), "the get was cancelled, which nobody asked for")
            self.assertIsInstance(get.exception(), AlreadyClosedError)
        await self.stop()

    async def test_an_operation_of_a_task_that_handled_an_earlier_cancellation_fails_as_closed(
        self,
    ) -> None:
        async def get_after_a_handled_cancellation() -> str | None:
            try:
                await asyncio.sleep(10)
            except asyncio.CancelledError:
                pass
            return await self.client.get(KEYS[0])

        await self.start()
        await self.redial_slowly(PRIMARY, self.primary, 1.5)
        get = asyncio.ensure_future(get_after_a_handled_cancellation())
        await asyncio.sleep(0)
        get.cancel()
        await wait_until(lambda: bool(self.client._redials), "the redial")
        await self.assert_a_cancelled_close_leaves_nothing_open()
        done, _ = await asyncio.wait({get}, timeout=1)
        self.assertEqual(done, {get}, "the get is still waiting")
        self.assertFalse(get.cancelled(), "the get was cancelled, which nobody asked for")
        self.assertIsInstance(get.exception(), AlreadyClosedError)
        await self.stop()

    async def test_a_cancelled_operation_waiting_for_the_redial_stays_cancelled(self) -> None:
        await self.start()
        await self.redial_slowly(PRIMARY, self.primary, 1.5)
        get = asyncio.ensure_future(self.client.get(KEYS[0]))
        await wait_until(lambda: bool(self.client._redials), "the redial")
        close = asyncio.ensure_future(self.client.close())
        await asyncio.sleep(0)
        close.cancel()
        get.cancel()
        await asyncio.wait({get, close}, timeout=1)
        self.assertTrue(get.cancelled())
        await self.stop()


class HedgedReadAtCloseTests(TwoNodes):
    async def get_a_key_only_the_primary_holds_after_the_replica_missed(
        self, redial_seconds: float
    ) -> "asyncio.Future[str | None]":
        await self.start(read_hedge_after=0.02)
        self.primary.store[KEYS[0].encode()] = b"v"
        await self.redial_slowly(PRIMARY, self.primary, redial_seconds)
        gets_before = self.replica.get_count
        get = asyncio.ensure_future(self.client.get(KEYS[0]))
        await wait_until(lambda: self.replica.get_count > gets_before, "the hedge leg")
        await asyncio.sleep(0.05)
        self.assertFalse(get.done(), "the get did not wait for the primary")
        return get

    async def assert_fails_as_closed(self, get: "asyncio.Future[str | None]") -> None:
        done, _ = await asyncio.wait({get}, timeout=1)
        self.assertEqual(done, {get}, "the get is still waiting")
        self.assertFalse(get.cancelled())
        self.assertIsInstance(
            get.exception(), AlreadyClosedError, "the replica's miss was taken for the answer"
        )

    async def test_a_get_waiting_for_its_primary_fails_as_closed(self) -> None:
        get = await self.get_a_key_only_the_primary_holds_after_the_replica_missed(0.3)
        await asyncio.wait_for(self.client.close(), 5)
        await self.assert_fails_as_closed(get)
        await self.stop()

    async def test_a_get_waiting_for_its_primary_fails_as_closed_when_the_close_is_cancelled(
        self,
    ) -> None:
        get = await self.get_a_key_only_the_primary_holds_after_the_replica_missed(1.5)
        with self.assertRaises(asyncio.TimeoutError):
            await asyncio.wait_for(self.client.close(), 0.2)
        await self.assert_fails_as_closed(get)
        await self.stop()

    async def test_a_get_whose_resent_primary_read_a_cancelled_close_ends_fails_as_closed(
        self,
    ) -> None:
        await self.start(read_hedge_after=0.02)
        self.primary.store[KEYS[0].encode()] = b"v"
        self.primary.drop_next_get()
        self.primary.delay_gets(1.5)
        get = asyncio.ensure_future(self.client.get(KEYS[0]))
        await wait_until(lambda: self.primary.get_count == 2, "the resent read")
        await wait_until(lambda: self.replica.get_count == 1, "the hedge leg")
        await asyncio.sleep(0.05)
        self.assertFalse(get.done(), "the get did not wait for the primary")
        with self.assertRaises(asyncio.TimeoutError):
            await asyncio.wait_for(self.client.close(), 0.2)
        await self.assert_fails_as_closed(get)
        await self.stop()

    async def test_a_hit_that_arrives_while_close_waits_is_still_returned(self) -> None:
        await self.start(read_hedge_after=0.02)
        self.replica.store[KEYS[0].encode()] = b"v"
        await self.redial_slowly(PRIMARY, self.primary, 0.3)
        self.replica.delay_next_get(0.3)
        get = asyncio.ensure_future(self.client.get(KEYS[0]))
        await wait_until(lambda: len(self.client._hedged_reads) == 2, "the hedge leg")
        await asyncio.wait_for(self.client.close(), 5)
        self.assertEqual(await asyncio.wait_for(get, 1), "v")
        await self.stop()


class CancelledWriteTests(TwoNodes):
    def holds(self, node: MockNode, key: str, value: bytes | None) -> bool:
        return node.store.get(key.encode()) == value

    async def cancel_once_the_primary_answered(
        self, write: Callable[[], Awaitable[object]], applied: Callable[[], bool]
    ) -> None:
        await self.redial_the_replica_slowly(0.4)
        call = asyncio.ensure_future(write())
        await wait_until(applied, "the primary to apply the write")
        await asyncio.sleep(0.1)
        self.assertFalse(call.done())
        call.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await call

    async def test_the_replica_still_gets_a_write_the_primary_answered(self) -> None:
        key = KEYS[0]
        stored = key.encode()

        async def delete_if_matches(client: NanocachedClient) -> None:
            found = await client.get_with_token(key)
            assert found is not None
            await client.delete_if_matches(key, found[1])

        writes: dict[str, tuple[Callable[[NanocachedClient], Awaitable[object]], bytes | None]] = {
            "set": (lambda c: c.set(key, "9"), b"9"),
            "delete": (lambda c: c.delete(key), None),
            "expiring touch": (lambda c: c.touch(key, 0), None),
            "expiring get": (lambda c: c.get_and_touch(key, 0), None),
            "incr": (lambda c: c.incr(key), b"6"),
            "replace_if_present": (lambda c: c.replace_if_present(key, "9"), b"9"),
            "delete_if_matches": (delete_if_matches, None),
        }
        for name, (write, want) in writes.items():
            with self.subTest(name):
                await self.start()
                self.primary.store[stored] = self.replica.store[stored] = b"5"
                await self.cancel_once_the_primary_answered(
                    partial(write, self.client), partial(self.holds, self.primary, key, want)
                )
                await wait_until(partial(self.holds, self.replica, key, want), "the replica")
                self.assertEqual(self.client.stats().replica_write_failures, 0)
                await self.stop()

    async def test_the_keys_of_a_batch_the_primary_answered_count_as_failed(self) -> None:
        writes: dict[str, Callable[[NanocachedClient], Awaitable[object]]] = {
            "set_many": lambda c: c.set_many(dict.fromkeys(KEYS, "9")),
            "touch_many": lambda c: c.touch_many(KEYS, 30),
            "expiring touch_many": lambda c: c.touch_many(KEYS, 0),
        }
        for name, write in writes.items():
            with self.subTest(name):
                await self.start()
                for key in KEYS:
                    self.primary.store[key.encode()] = self.replica.store[key.encode()] = b"5"
                await self.cancel_once_the_primary_answered(
                    partial(write, self.client), lambda: True
                )
                self.assertEqual(self.client.stats().replica_write_failures, len(KEYS))
                await self.stop()

    async def test_a_batch_no_primary_answered_counts_nothing(self) -> None:
        await self.start()
        self.primary.go_silent_after_handshake()
        await self.cancel_once_the_primary_answered(
            lambda: self.client.set_many(dict.fromkeys(KEYS, "9")), lambda: True
        )
        self.assertEqual(self.client.stats().replica_write_failures, 0)
        await self.stop()

    async def test_a_cancelled_batch_counts_only_the_chunks_a_replica_had_not_answered(
        self,
    ) -> None:
        chunk = 400
        ring = HashRing([PRIMARY, REPLICA])
        candidates = (f"k{i}" for i in range(4 * chunk))
        keys = [k for k in candidates if ring.owners(k.encode(), 2)[0] == PRIMARY][: chunk + 100]
        self.assertEqual(len(keys), chunk + 100)
        writes: dict[str, Callable[[NanocachedClient], Awaitable[object]]] = {
            "set": lambda c: c.set_many(dict.fromkeys(keys, "9")),
            "touch": lambda c: c.touch_many(keys, 30),
            "expire": lambda c: c.touch_many(keys, 0),
        }
        for primary_chunks, replica_chunks, failures, expiring_failures in [
            (None, 1, 100, 100),
            (1, 0, chunk, chunk),
            (1, None, 0, chunk),
        ]:
            for name, write in writes.items():
                with self.subTest(name, primary=primary_chunks, replica=replica_chunks):
                    await self.start()
                    for key in keys:
                        self.primary.store[key.encode()] = self.replica.store[key.encode()] = b"5"
                    self.primary.batches_until_silent = primary_chunks
                    self.replica.batches_until_silent = replica_chunks
                    with self.assertRaises(asyncio.TimeoutError):
                        await asyncio.wait_for(write(self.client), 0.5)
                    self.assertEqual(
                        self.client.stats().replica_write_failures,
                        expiring_failures if name == "expire" else failures,
                    )
                    await self.stop()

    async def test_a_replica_that_refuses_after_the_cancellation_counts_as_failed(self) -> None:
        await self.start()
        self.replica.answer_wrong_node_on_set_once()
        await self.cancel_once_the_primary_answered(
            lambda: self.client.set(KEYS[0], "9"), partial(self.holds, self.primary, KEYS[0], b"9")
        )
        await wait_until(
            lambda: self.client.stats().replica_write_failures == 1, "the refusal to be counted"
        )
        await self.stop()


class HeldHandshakes:
    def __init__(self) -> None:
        self.addresses: list[str] = []
        self.dialed: set[str] = set()
        self.fail_them = asyncio.Event()
        self._servers: list[asyncio.Server] = []

    async def start(self, count: int) -> "HeldHandshakes":
        for _ in range(count):
            server = await asyncio.start_server(self._hold, "127.0.0.1", 0)
            self._servers.append(server)
            self.addresses.append(f"127.0.0.1:{server.sockets[0].getsockname()[1]}")
        return self

    async def _hold(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        host, port = writer.get_extra_info("sockname")[:2]
        self.dialed.add(f"{host}:{port}")
        await self.fail_them.wait()
        writer.close()

    async def close(self) -> None:
        self.fail_them.set()
        for server in self._servers:
            server.close()
            await server.wait_closed()


class ProxyFailoverAtCloseTests(unittest.IsolatedAsyncioTestCase):
    async def start(self, held_proxies: int, held_discoveries: int = 0) -> None:
        self.proxy = await MockNode().start()
        self.discovery = await MockDiscovery([], proxies=[("live", self.proxy.address)]).start()
        self.held_proxies = await HeldHandshakes().start(held_proxies)
        self.held_discoveries = await HeldHandshakes().start(held_discoveries)
        self.addAsyncCleanup(self.stop)
        self.client = await NanocachedClient.connect(
            [
                ("127.0.0.1", self.discovery.port),
                *(
                    ("127.0.0.1", int(address.rpartition(":")[2]))
                    for address in self.held_discoveries.addresses
                ),
            ],
            via_proxy=True,
        )
        self.discovery.set_proxies(
            [(f"held-{address}", address) for address in self.held_proxies.addresses]
        )
        await self.proxy.close()
        await wait_until(
            lambda: cast(Connection, self.client._single).closed, "the proxy to disconnect"
        )

    async def stop(self) -> None:
        await self.held_proxies.close()
        await self.held_discoveries.close()
        if not self.client.closed:
            await asyncio.wait_for(self.client.close(), 5)
        await self.discovery.close()
        await self.proxy.close()

    async def close_during_the_first_dial_of(self, held: HeldHandshakes) -> BaseException | None:
        get = asyncio.ensure_future(self.client.get("k"))
        await wait_until(lambda: len(held.dialed) == 1, "the failover to reach a held address")
        close = asyncio.ensure_future(self.client.close())
        await wait_until(lambda: self.client.closed, "close() to start")
        held.fail_them.set()
        await asyncio.wait_for(close, 5)
        done, _ = await asyncio.wait({get}, timeout=5)
        self.assertEqual(done, {get}, "the get is still waiting")
        return get.exception()

    async def test_a_get_closed_while_other_proxies_remain_dials_none_of_them(self) -> None:
        await self.start(held_proxies=3)
        error = await self.close_during_the_first_dial_of(self.held_proxies)
        self.assertEqual(len(self.held_proxies.dialed), 1, self.held_proxies.dialed)
        self.assertIsInstance(error, AlreadyClosedError)

    async def test_a_get_closed_during_the_dial_of_the_last_proxy_fails_as_closed(self) -> None:
        await self.start(held_proxies=1)
        error = await self.close_during_the_first_dial_of(self.held_proxies)
        self.assertIsInstance(error, AlreadyClosedError)

    async def test_a_get_closed_while_it_asks_discovery_asks_no_further_address(self) -> None:
        await self.start(held_proxies=1, held_discoveries=3)
        await self.discovery.close()
        error = await self.close_during_the_first_dial_of(self.held_discoveries)
        self.assertEqual(len(self.held_discoveries.dialed), 1, self.held_discoveries.dialed)
        self.assertIsInstance(error, AlreadyClosedError)
        self.assertEqual(self.held_proxies.dialed, set())

    async def test_a_get_closed_during_the_last_discovery_address_fails_as_closed(self) -> None:
        await self.start(held_proxies=1, held_discoveries=1)
        await self.discovery.close()
        error = await self.close_during_the_first_dial_of(self.held_discoveries)
        self.assertIsInstance(error, AlreadyClosedError)
        self.assertEqual(self.held_proxies.dialed, set())


class StalledTlsNode:
    def __init__(self, acknowledges: bool = True) -> None:
        self._acknowledges = acknowledges
        self._listener = socket.socket()
        self._listener.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        self._listener.bind(("127.0.0.1", 0))
        self._listener.listen()
        self.port = self._listener.getsockname()[1]
        self._context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        self._context.load_cert_chain(
            TLS_FIXTURES / "tls-test-server.pem", TLS_FIXTURES / "tls-test-server-key.pem"
        )
        self._connection: ssl.SSLSocket | None = None
        self._thread = threading.Thread(target=self._handshake, daemon=True)
        self._thread.start()

    def _handshake(self) -> None:
        accepted, _ = self._listener.accept()
        accepted.settimeout(5)
        self._connection = self._context.wrap_socket(accepted, server_side=True)
        if self._acknowledges:
            self._connection.recv(1024)
            self._connection.sendall(b"On\n")

    def close(self) -> None:
        self._thread.join(5)
        if self._connection is not None:
            self._connection.close()
        self._listener.close()


class StalledTlsPeerTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        trusting = ssl.create_default_context(cafile=str(TLS_FIXTURES / "tls-test-ca.pem"))
        trusting.verify_flags &= ~ssl.VERIFY_X509_STRICT
        self.enterContext(
            mock.patch("nanocached._client._build_ssl_context", return_value=trusting)
        )
        self.sockets: list[socket.socket] = []
        real_open_connection = asyncio.open_connection

        async def open_connection(
            *args: Any, **kwargs: Any
        ) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
            reader, writer = await real_open_connection(*args, **kwargs)
            self.sockets.append(writer.get_extra_info("socket"))
            return reader, writer

        self.enterContext(mock.patch("asyncio.open_connection", open_connection))

    async def assert_the_socket_is_closed(self) -> None:
        await asyncio.sleep(0.2)
        self.assertEqual([opened.fileno() for opened in self.sockets], [-1])

    async def test_close_releases_an_idle_connection(self) -> None:
        node = StalledTlsNode()
        self.addCleanup(node.close)
        client = await NanocachedClient.connect([("127.0.0.1", node.port)], tls=True)
        await asyncio.wait_for(client.close(), 5)
        await self.assert_the_socket_is_closed()

    async def test_close_releases_a_connection_blocked_in_a_write(self) -> None:
        node = StalledTlsNode()
        self.addCleanup(node.close)
        client = await NanocachedClient.connect([("127.0.0.1", node.port)], tls=True)
        call = asyncio.ensure_future(client.set("k", b"x" * 900_000))
        await asyncio.sleep(0.3)
        await asyncio.wait_for(client.close(), 5)
        with self.assertRaises(ConnectionError):
            await asyncio.wait_for(call, 5)
        await self.assert_the_socket_is_closed()

    async def test_a_connect_that_times_out_releases_its_connection(self) -> None:
        node = StalledTlsNode(acknowledges=False)
        self.addCleanup(node.close)
        with self.assertRaises(ConnectFailedError):
            await NanocachedClient.connect([("127.0.0.1", node.port)], tls=True)
        await self.assert_the_socket_is_closed()


if __name__ == "__main__":
    unittest.main()
