import asyncio
import unittest

from mock_servers import MockDiscovery, MockNode
from nanocached import (
    AlreadyClosedError,
    NanocachedClient,
    PartialWrongNodeError,
    WrongNodeError,
)
from nanocached._hashring import HashRing
from test_close import wait_until

NAMES = ["5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6", "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47"]
KEY = "k"
READ_PATHS = {"plain": None, "hedged": 10.0}


def owners_of(key: str) -> list[str]:
    return HashRing(NAMES).owners(key.encode(), 2)


class RefusingPrimaryReadTests(unittest.IsolatedAsyncioTestCase):
    async def start(self, read_hedge_after: float | None = None) -> None:
        nodes = {name: await MockNode().start() for name in NAMES}
        self.discovery = await MockDiscovery(
            [(name, node.address) for name, node in nodes.items()], replication=2
        ).start()
        self.client = await NanocachedClient.connect(
            [("127.0.0.1", self.discovery.port)], read_hedge_after=read_hedge_after
        )
        for node in nodes.values():
            self.addAsyncCleanup(node.close)
        self.addAsyncCleanup(self.discovery.close)
        self.addAsyncCleanup(self.client.close)
        self.primary, self.replica = (nodes[name] for name in owners_of(KEY))
        await self.client.set(KEY, "v")
        await asyncio.sleep(0.3)

    async def test_a_get_reads_the_replica_when_the_primary_still_refuses_after_the_refresh(
        self,
    ) -> None:
        for path, read_hedge_after in READ_PATHS.items():
            with self.subTest(path):
                await self.start(read_hedge_after)
                self.primary._wrong_node_replies = 2
                lists = self.discovery.list_count

                self.assertEqual(await self.client.get(KEY), "v")

                self.assertEqual(self.discovery.list_count - lists, 1)
                self.assertEqual((self.primary.get_count, self.replica.get_count), (2, 1))

    async def test_a_get_with_token_reads_the_replica_too(self) -> None:
        await self.start()
        self.primary._wrong_node_replies = 2

        found = await self.client.get_with_token(KEY)

        assert found is not None
        self.assertEqual(found[0], b"v")

    async def test_a_get_fails_as_wrong_node_when_every_owner_refuses(self) -> None:
        for path, read_hedge_after in READ_PATHS.items():
            with self.subTest(path):
                await self.start(read_hedge_after)
                self.primary._wrong_node_replies = 2
                self.replica._wrong_node_replies = 1

                with self.assertRaises(WrongNodeError):
                    await self.client.get(KEY)

    async def test_a_get_fails_as_wrong_node_when_the_replica_is_unreachable(self) -> None:
        for path, read_hedge_after in READ_PATHS.items():
            with self.subTest(path):
                await self.start(read_hedge_after)
                self.primary._wrong_node_replies = 2
                await self.replica.close()

                with self.assertRaises(WrongNodeError):
                    await self.client.get(KEY)

    async def test_a_read_ended_by_close_fails_as_closed_after_the_primary_refused(self) -> None:
        for read in ("get", "get_many"):
            with self.subTest(read):
                await self.start()
                self.primary._wrong_node_replies = 2
                self.primary.answer_wrong_node_for_keys({KEY.encode()}, times=2)
                self.replica.go_silent_after_handshake()
                argument = KEY if read == "get" else [KEY]
                pending = asyncio.ensure_future(getattr(self.client, read)(argument))
                await wait_until(
                    lambda: self.replica.get_count + self.replica.multi_get_count > 0,
                    "the replica to be asked",
                )

                await self.client.close()

                with self.assertRaises(AlreadyClosedError):
                    await pending

    async def test_get_many_reads_the_replica_when_the_primary_still_refuses_after_the_refresh(
        self,
    ) -> None:
        await self.start()
        other = next(k for k in map(str, range(99)) if owners_of(k)[0] != owners_of(KEY)[0])
        await self.client.set(other, "o")
        self.primary.answer_wrong_node_for_keys({KEY.encode()}, times=2)

        self.assertEqual(await self.client.get_many([KEY, other]), {KEY: "v", other: "o"})

    async def test_get_many_fails_as_wrong_node_when_every_owner_refuses(self) -> None:
        await self.start()
        self.primary.answer_wrong_node_for_keys({KEY.encode()}, times=2)
        self.replica.answer_wrong_node_for_keys({KEY.encode()}, times=1)

        with self.assertRaises(PartialWrongNodeError) as raised:
            await self.client.get_many([KEY])
        self.assertEqual(raised.exception.partial_values, {})

    async def test_get_many_fails_as_wrong_node_when_the_replica_is_unreachable(self) -> None:
        await self.start()
        self.primary.answer_wrong_node_for_keys({KEY.encode()}, times=2)
        await self.replica.close()

        with self.assertRaises(PartialWrongNodeError) as raised:
            await self.client.get_many([KEY])
        self.assertEqual(raised.exception.partial_values, {})


if __name__ == "__main__":
    unittest.main()
