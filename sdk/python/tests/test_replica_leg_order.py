import asyncio
import unittest
from unittest import mock

from mock_servers import MockNode
from nanocached import ConnectFailedError, ConnectionLostError
from nanocached._hashring import HashRing
from nanocached._write_order import WriteOrder
from test_owner_tracking import ADDED, OLD, REFUSING, Cluster, wait_until


def set_to(value, **options):
    return lambda client, key: client.set(key, value, **options)


def set_many_to(value):
    return lambda client, key: client.set_many({key: value})


def set_to_other(value):
    return lambda client, key: client.set(key + "-other", value)


def promoted_over_added(key):
    return HashRing([REFUSING, ADDED]).owners(key.encode(), 2)[0] == REFUSING


async def delete(client, key):
    await client.delete(key)


async def delete_if_matches(client, key):
    _, token = await client.get_with_token(key)
    assert await client.delete_if_matches(key, token)


class ReplicaLegOrderTests(unittest.IsolatedAsyncioTestCase):
    async def cluster(self) -> Cluster:
        cluster = await Cluster().start(
            [OLD, REFUSING, ADDED], [OLD, REFUSING], fire_and_forget_replicas=True
        )
        self.addAsyncCleanup(cluster.close)
        return cluster

    async def hold_a_leg(self, replica: MockNode, write) -> None:
        replica.answer_retryable()
        await write
        await wait_until(lambda: replica._retryable_replies == 0, "the replica to put the leg off")

    async def test_a_leg_that_lands_late_does_not_undo_a_later_write(self):
        rounds = {
            "set, set": (None, set_to("old"), set_to("new"), b"new"),
            "set, delete": (None, set_to("old"), delete, None),
            "set, expiring touch": (None, set_to("old"), lambda c, k: c.touch(k, 0), None),
            "set, expiring get": (None, set_to("old"), lambda c, k: c.get_and_touch(k, 0), None),
            "set, clear": (None, set_to("old"), lambda c, k: c.namespace("").clear(), None),
            "set, clear all": (None, set_to("old"), lambda c, k: c.clear_all(), None),
            "set, incr": (None, set_to("1"), lambda c, k: c.incr(k), b"2"),
            "set, conditional set": (
                None,
                set_to("old"),
                lambda c, k: c.replace_if_present(k, "new"),
                b"new",
            ),
            "set, conditional delete": (None, set_to("old"), delete_if_matches, None),
            "set, batched set": (None, set_to("old"), set_many_to("new"), b"new"),
            "set, batched expiring touch": (
                None,
                set_to("old"),
                lambda c, k: c.touch_many([k], 0),
                None,
            ),
            "set, batched expiring get": (
                None,
                set_to("old"),
                lambda c, k: c.get_many_and_touch([k], 0),
                None,
            ),
            "delete, set": (b"old", delete, set_to("new"), b"new"),
            "expiring touch, set": (b"old", lambda c, k: c.touch(k, 0), set_to("new"), b"new"),
            "incr, set": (b"1", lambda c, k: c.incr(k), set_to("new"), b"new"),
            "conditional set, set": (
                None,
                lambda c, k: c.put_if_absent(k, "old"),
                set_to("new"),
                b"new",
            ),
            "conditional delete, set": (b"old", delete_if_matches, set_to("new"), b"new"),
            "batched set, set": (None, set_many_to("old"), set_to("new"), b"new"),
            "batched expiring touch, set": (
                b"old",
                lambda c, k: c.touch_many([k], 0),
                set_to("new"),
                b"new",
            ),
            "set, set of another key": (None, set_to("old"), set_to_other("new"), b"old"),
            "set, touch that keeps the key": (
                None,
                set_to("old"),
                lambda c, k: c.touch(k, 300),
                b"old",
            ),
            "set, clear of another namespace": (
                None,
                set_to("old"),
                lambda c, k: c.namespace("ns").clear(),
                b"old",
            ),
        }

        async def run(stored, earlier, later):
            cluster = await self.cluster()
            key = cluster.keys[0]
            if stored is not None:
                cluster.store_everywhere(key, stored)
            await self.hold_a_leg(cluster.nodes[REFUSING], earlier(cluster.client, key))
            await later(cluster.client, key)
            await cluster.drained()
            return (
                cluster.nodes[OLD].store.get(key.encode()),
                cluster.nodes[REFUSING].store.get(key.encode()),
                cluster.client.stats().replica_write_failures,
                len(cluster.client._write_order),
            )

        ended = await asyncio.gather(
            *(run(*spec[:3]) for spec in rounds.values()), return_exceptions=True
        )
        for (name, spec), held in zip(rounds.items(), ended, strict=True):
            with self.subTest(name):
                self.assertEqual(held, (spec[3], spec[3], 0, 0))

    async def test_a_batch_leg_leaves_out_only_the_key_written_since(self):
        cluster = await self.cluster()
        rewritten, untouched = cluster.keys[:2]
        replica = cluster.nodes[REFUSING]
        await self.hold_a_leg(
            replica, cluster.client.set_many({rewritten: "old", untouched: "kept"})
        )
        await cluster.client.set(rewritten, "new")
        await cluster.drained()
        self.assertEqual(replica.store[rewritten.encode()], b"new")
        self.assertEqual(replica.store[untouched.encode()], b"kept")
        self.assertEqual(cluster.client.stats().replica_write_failures, 0)

    async def test_the_second_frame_of_a_batch_leg_leaves_out_only_the_key_written_since(self):
        for name, batch, value, ttl in [
            ("touch_many", lambda c, keys: c.touch_many(keys, 0), None, None),
            ("get_many_and_touch", lambda c, keys: c.get_many_and_touch(keys, 300), b"old", 300),
        ]:
            with self.subTest(name):
                cluster = await self.cluster()
                primary, replica = cluster.nodes[OLD], cluster.nodes[REFUSING]
                keys = [f"b{i}" for i in range(4000)]
                keys = [
                    key for key in keys if cluster.client._owner_names(b"", key.encode())[0] == OLD
                ][:402]
                self.assertEqual(len(keys), 402)
                for key in keys:
                    cluster.store_everywhere(key, b"old")
                untouched, rewritten = keys[-2].encode(), keys[-1].encode()
                await self.hold_a_leg(replica, batch(cluster.client, keys))
                await cluster.client.set(keys[-1], "new", ttl_seconds=10)
                await cluster.drained()
                for node in (primary, replica):
                    self.assertEqual(node.store.get(rewritten), b"new")
                    self.assertEqual(node.entry_ttl.get((b"", rewritten)), 10)
                    self.assertEqual(node.store.get(untouched), value)
                    self.assertEqual(node.entry_ttl.get((b"", untouched)), ttl)
                self.assertEqual(cluster.client.stats().replica_write_failures, 0)

    async def test_a_late_leg_does_not_undo_a_write_to_the_node_that_became_the_primary(self):
        rounds = {
            "set": (set_to("7"), b"7"),
            "incr": (lambda c, k: c.incr(k), b"2"),
            "conditional set": (lambda c, k: c.replace_if_present(k, "7"), b"7"),
            "conditional delete": (delete_if_matches, None),
            "expiring get": (lambda c, k: c.get_and_touch(k, 0), None),
            "batched expiring get": (lambda c, k: c.get_many_and_touch([k], 0), None),
        }
        for name, (later, expected) in rounds.items():
            with self.subTest(name):
                cluster = await self.cluster()
                promoted = cluster.nodes[REFUSING]
                key = next(
                    key for key in cluster.keys + cluster.kept_keys if promoted_over_added(key)
                )
                cluster.store_everywhere(key, b"1")
                await self.hold_a_leg(promoted, cluster.client.set(key, "1"))
                await cluster.refresh_to([REFUSING, ADDED])
                self.assertEqual(cluster.client._owner_names(b"", key.encode())[0], REFUSING)
                await later(cluster.client, key)
                await cluster.drained()
                self.assertEqual(promoted.store.get(key.encode()), expected)

    async def promoted_scene(self) -> tuple[Cluster, str, MockNode]:
        cluster = await self.cluster()
        key = next(key for key in cluster.keys + cluster.kept_keys if promoted_over_added(key))
        cluster.store_everywhere(key, b"1")
        return cluster, key, cluster.nodes[REFUSING]

    async def test_an_expiring_get_overtakes_a_late_leg_before_it_is_answered(self):
        cluster, key, promoted = await self.promoted_scene()
        await self.hold_a_leg(promoted, cluster.client.set(key, "1"))
        await cluster.refresh_to([REFUSING, ADDED])
        connection = cluster.client._members[REFUSING].connection
        get_and_touch = connection.get_and_touch

        async def answered_late(*args):
            value = await get_and_touch(*args)
            await asyncio.sleep(0.2)
            return value

        with mock.patch.object(connection, "get_and_touch", answered_late):
            await cluster.client.get_and_touch(key, 0)
        await cluster.drained()
        self.assertIsNone(promoted.store.get(key.encode()))

    async def test_a_later_write_cancelled_before_it_is_sent_does_not_stop_a_leg(self):
        cluster, key, promoted = await self.promoted_scene()
        await self.hold_a_leg(promoted, cluster.client.set(key, "old"))
        await cluster.refresh_to([REFUSING, ADDED])

        given_up = asyncio.Event()

        async def never_connected(_name):
            await given_up.wait()
            raise ConnectFailedError("unreachable")

        with mock.patch.object(cluster.client, "_member_connection", never_connected):
            later = asyncio.ensure_future(cluster.client.set(key, "new"))
            await asyncio.sleep(0.01)
            later.cancel()
            await asyncio.wait([later])
            given_up.set()
        await cluster.drained()
        self.assertEqual(promoted.store.get(key.encode()), b"old")

    async def test_a_reply_lost_by_the_old_primary_does_not_stop_a_leg_to_the_new_one(self):
        cluster, key, promoted = await self.promoted_scene()
        await self.hold_a_leg(promoted, cluster.client.set(key, "old"))
        member_connection = cluster.client._member_connection

        async def lost(*_args):
            await cluster.refresh_to([REFUSING, ADDED])
            raise ConnectionLostError("lost")

        async def promoted_unreachable(name):
            if name == REFUSING:
                raise ConnectFailedError("unreachable")
            return await member_connection(name)

        with (
            mock.patch.object(await member_connection(OLD), "delete", lost),
            mock.patch.object(cluster.client, "_member_connection", promoted_unreachable),
            self.assertRaises(ConnectionLostError),
        ):
            await cluster.client.delete(key)
        await cluster.drained()
        self.assertEqual(promoted.store.get(key.encode()), b"old")


class LegAdmissionTests(unittest.TestCase):
    def test_a_follow_up_overtakes_the_older_legs_to_its_node(self):
        order = WriteOrder(set(), lambda _error: True)
        earlier = order.begin(b"", [b"k"], True)
        earlier.settle(True)
        later = order.begin(b"", [b"k"], True)
        later.settle(True)
        self.assertTrue(later.admits("a", [b"k"])())
        self.assertFalse(earlier.leg_to("a")())
        self.assertTrue(earlier.leg_to("b")())


if __name__ == "__main__":
    unittest.main()
