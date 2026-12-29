"""Issue #2516: a detached follow-up leaves out the keys written since, and
an owner already tried is skipped by name after a mid-call refresh."""

import asyncio
import unittest
from unittest import mock

from mock_servers import MockDiscovery, MockNode
from nanocached import ConnectionLostError, NanocachedClient
from nanocached import _client as client_module
from nanocached import _connection as connection_module
from nanocached._client import _FORCED_REFRESH_MIN_INTERVAL, _MultiSetTracker, _ReplicaFanout
from nanocached._hashring import HashRing

OLD, REFUSING, ADDED = "node-old", "node-refusing", "node-added"


async def wait_until(condition, what: str) -> None:
    for _ in range(5000):
        if condition():
            return
        await asyncio.sleep(0.001)
    raise AssertionError(f"timed out waiting for {what}")


class Cluster:
    """Nodes by name plus a client; ``keys`` move their primary from OLD to
    ADDED when discovery replaces REFUSING with ADDED."""

    def __init__(self) -> None:
        self.nodes: dict[str, MockNode] = {}
        before, after = HashRing([OLD, REFUSING]), HashRing([OLD, ADDED])
        candidates = (f"k{i}" for i in range(500))
        self.keys = [
            key
            for key in candidates
            if before.owners(key.encode(), 2)[0] == OLD
            and after.owners(key.encode(), 2)[0] == ADDED
        ]
        self.kept_keys = [
            key
            for key in (f"k{i}" for i in range(500))
            if before.owners(key.encode(), 2)[0] == OLD and after.owners(key.encode(), 2)[0] == OLD
        ]

    async def start(self, names, listed, **options) -> "Cluster":
        for name in names:
            self.nodes[name] = await MockNode().start()
        self.discovery = await MockDiscovery(self.roster(listed), replication=2).start()
        self.client = await NanocachedClient.connect(
            [("127.0.0.1", self.discovery.port)], **options
        )
        await asyncio.sleep(_FORCED_REFRESH_MIN_INTERVAL + 0.05)
        return self

    async def close(self) -> None:
        await asyncio.wait_for(self.client.close(), 5)
        await self.discovery.close()
        for node in self.nodes.values():
            await node.close()

    def roster(self, names) -> list[tuple[str, str]]:
        return [(name, self.nodes[name].address) for name in names]

    def store_everywhere(self, key: str, value: bytes) -> None:
        for node in self.nodes.values():
            node.store[key.encode()] = value

    async def refresh_to(self, names) -> None:
        self.discovery.nodes = self.roster(names)
        await self.client._maybe_refresh(force=True)

    async def drained(self) -> None:
        await wait_until(
            lambda: (
                not self.client._background_replica_writes and not self.client._write_order.waiting
            ),
            "the detached legs to finish",
        )

    async def refuse_while_a_refresh_runs(self, write) -> None:
        """Runs ``write`` so that REFUSING answers its replica legs ``W``
        while a refresh that began earlier is still running, and returns
        once that refresh installed ADDED: the follow-ups still wait for a
        refresh of their own."""
        self.discovery.nodes = self.roster([OLD, ADDED])
        self.discovery.delay_lists(0.2)
        refusing = self.nodes[REFUSING]
        fetches = self.discovery.list_count
        refusing.answer_wrong_node_on_set_once()
        await self.client.set(self.keys[2], "opens the refresh")
        await wait_until(lambda: self.discovery.list_count == fetches + 1, "the first refresh")
        for _ in range(100):
            refusing.answer_wrong_node_once()
        refusing.answer_wrong_node_for_keys({key.encode() for key in self.keys}, times=100)
        await write()
        await wait_until(lambda: ADDED in self.client._members, "the new list")


class DetachedFollowUpTests(unittest.IsolatedAsyncioTestCase):
    async def cluster(self) -> Cluster:
        cluster = await Cluster().start(
            [OLD, REFUSING, ADDED], [OLD, REFUSING], fire_and_forget_replicas=True
        )
        self.addAsyncCleanup(cluster.close)
        return cluster

    async def test_a_follow_up_leaves_out_a_key_a_later_call_has_written(self):
        async def conditional_delete(client, key):
            await client.set(key, "new")
            _, token = await client.get_with_token(key)
            self.assertTrue(await client.delete_if_matches(key, token))

        def set_to(value):
            return lambda client, key: client.set(key, value)

        rounds = {
            "set then set": (None, set_to("old"), set_to("new"), b"new"),
            "set then delete": (None, set_to("old"), lambda c, k: c.delete(k), None),
            "set then expiring touch": (None, set_to("old"), lambda c, k: c.touch(k, 0), None),
            "set then expiring get": (
                None,
                set_to("old"),
                lambda c, k: c.get_and_touch(k, 0),
                None,
            ),
            "set then clear": (None, set_to("old"), lambda c, k: c.namespace("").clear(), None),
            "set then clear all": (None, set_to("old"), lambda c, k: c.clear_all(), None),
            "delete then set": (b"old", lambda c, k: c.delete(k), set_to("new"), b"new"),
            "expiring touch then set": (
                b"old",
                lambda c, k: c.touch(k, 0),
                set_to("new"),
                b"new",
            ),
            "incr then incr": (b"5", lambda c, k: c.incr(k), lambda c, k: c.incr(k, 5), b"10"),
            "conditional set then conditional delete": (
                None,
                lambda c, k: c.put_if_absent(k, "old"),
                conditional_delete,
                None,
            ),
            "batched set then set": (
                None,
                lambda c, k: c.set_many({k: "old"}),
                set_to("new"),
                b"new",
            ),
            "set then batched set": (
                None,
                set_to("old"),
                lambda c, k: c.set_many({k: "new"}),
                b"new",
            ),
            "batched expiring touch then set": (
                b"old",
                lambda c, k: c.touch_many([k], 0),
                set_to("new"),
                b"new",
            ),
            "set then batched expiring touch": (
                None,
                set_to("old"),
                lambda c, k: c.touch_many([k], 0),
                None,
            ),
        }

        async def run(name, stored, earlier, later) -> bytes | None:
            cluster = await self.cluster()
            key, untouched = cluster.keys[:2]
            if stored is not None:
                cluster.store_everywhere(key, stored)

            async def write():
                await earlier(cluster.client, key)
                await cluster.client.set(untouched, "kept")

            await cluster.refuse_while_a_refresh_runs(write)
            await later(cluster.client, key)
            await cluster.drained()
            self.assertEqual(len(cluster.client._write_order), 0, name)
            added = cluster.nodes[ADDED].store
            if "clear" not in name:
                self.assertEqual(added.get(untouched.encode()), b"kept", name)
            return added.get(key.encode())

        held = await asyncio.gather(
            *(run(name, *spec[:3]) for name, spec in rounds.items()), return_exceptions=True
        )
        for (name, spec), value in zip(rounds.items(), held, strict=True):
            with self.subTest(name):
                self.assertEqual(value, spec[3])

    async def test_a_batch_follow_up_leaves_out_only_the_keys_written_since(self):
        cluster = await self.cluster()
        rewritten, untouched = cluster.keys[:2]
        await cluster.refuse_while_a_refresh_runs(
            lambda: cluster.client.set_many({rewritten: "old", untouched: "kept"})
        )
        await cluster.client.set(rewritten, "new")
        await cluster.drained()
        added = cluster.nodes[ADDED].store
        self.assertEqual(added.get(untouched.encode()), b"kept")
        self.assertEqual(added.get(rewritten.encode()), b"new")

    async def test_a_later_call_that_wrote_nothing_does_not_stop_the_follow_up(self):
        rounds = {
            "increment of a missing key": (
                lambda c, k: c.delete(k),
                lambda c, k: c.incr(k),
                None,
                None,
            ),
            "put if absent of a present key": (
                lambda c, k: c.set(k, "new"),
                lambda c, k: c.put_if_absent(k, "other"),
                False,
                b"new",
            ),
            "conditional delete that does not match": (
                lambda c, k: c.set(k, "new"),
                lambda c, k: c.delete_if_matches(k, "0" * 32),
                False,
                b"new",
            ),
        }
        for name, (earlier, later, answer, want) in rounds.items():
            with self.subTest(name):
                cluster = await self.cluster()
                key = cluster.keys[0]
                cluster.store_everywhere(key, b"old")

                async def write(cluster=cluster, key=key, earlier=earlier, later=later):
                    await earlier(cluster.client, key)
                    self.assertEqual(await later(cluster.client, key), answer)

                await cluster.refuse_while_a_refresh_runs(write)
                await cluster.drained()
                self.assertEqual(cluster.nodes[ADDED].store.get(key.encode()), want)

    async def send_a_slow_follow_up(self, cluster: Cluster, key: str) -> None:
        cluster.discovery.nodes = cluster.roster([OLD, ADDED])
        cluster.nodes[ADDED].delay_sets(1.5)
        cluster.nodes[REFUSING].answer_wrong_node_once()
        await cluster.client.set(key, "old")
        await wait_until(lambda: cluster.nodes[ADDED].set_count == 1, "the follow-up to be sent")

    async def test_a_write_does_not_wait_for_a_follow_up_being_sent(self):
        cluster = await self.cluster()
        key = cluster.kept_keys[0]
        await self.send_a_slow_follow_up(cluster, key)
        await asyncio.wait_for(cluster.client.set(key, "new"), 0.7)
        await cluster.drained()
        added = cluster.nodes[ADDED]
        self.assertEqual((added.set_count, added.store.get(key.encode())), (2, b"new"))

    async def test_calls_on_a_key_keep_their_order_during_a_follow_up_of_another_key(self):
        cluster = await self.cluster()
        followed_up, key = cluster.kept_keys[:2]
        await self.send_a_slow_follow_up(cluster, followed_up)
        first = asyncio.ensure_future(cluster.client.set_many({followed_up: "x", key: "first"}))
        second = asyncio.ensure_future(cluster.client.set_many({key: "second"}))
        await asyncio.wait_for(asyncio.gather(first, second), 5)
        self.assertEqual(cluster.nodes[OLD].store.get(key.encode()), b"second")
        await cluster.drained()

    async def test_only_the_chunk_of_a_batch_that_was_sent_may_have_been_written(self):
        cluster = await Cluster().start([OLD], [OLD], fire_and_forget_replicas=True)
        self.addAsyncCleanup(cluster.close)
        cluster.nodes[OLD].fail_multi_set_after(1)
        keys, values = [b"stored", b"lost", b"unsent"], [bytes(600 * 1024)] * 3
        tracker = _MultiSetTracker()
        with cluster.client._write_call(b"", keys) as call:
            retry = await asyncio.wait_for(
                cluster.client._multi_set_pass(b"", keys, values, 0, None, tracker, call), 5
            )
        self.assertEqual(retry, [1, 2])
        self.assertEqual(tracker.written(keys), {b"stored", b"lost"})

    async def test_a_batched_set_remembers_a_lost_reply_whatever_the_resend_answers(self):
        for name, refused, want in [("wrong node", {b"k"}, [0]), ("stored", set(), [])]:
            with self.subTest(name):
                cluster = await Cluster().start([OLD], [OLD], fire_and_forget_replicas=True)
                self.addAsyncCleanup(cluster.close)
                node = cluster.nodes[OLD]
                node.fail_multi_set_after(0)
                tracker = _MultiSetTracker()

                async def attempt(retry, cluster=cluster, tracker=tracker):
                    with cluster.client._write_call(b"", [b"k"]) as call:
                        return await asyncio.wait_for(
                            cluster.client._multi_set_pass(
                                b"", [b"k"], [b"v"], 0, retry, tracker, call
                            ),
                            5,
                        )

                self.assertEqual(await attempt(None), [0])
                node.answer_wrong_node_for_keys(refused)
                self.assertEqual(await attempt([0]), want)
                self.assertEqual(tracker.written([b"k"]), {b"k"})

    async def held_follow_up(self, cluster: Cluster):
        client, key = cluster.client, cluster.keys[0].encode()
        await cluster.refresh_to([OLD, ADDED])
        await asyncio.sleep(_FORCED_REFRESH_MIN_INTERVAL + 0.05)
        earlier = client._write_order.begin(b"", [key], True)
        earlier.settle(True)
        later = client._write_order.begin(b"", [key], True)
        fan = _ReplicaFanout(
            b"",
            key,
            lambda connection, admit: connection.set(key, b"v", 0, b"", admit),
            [OLD, REFUSING],
            earlier,
            True,
        )

        async def leg():
            await client._send_to_added_owners(fan, asyncio.current_task())

        def detach():
            task = asyncio.ensure_future(leg())
            earlier.detach(task)
            return task

        return earlier, later, fan, detach

    async def test_a_follow_up_that_waits_for_a_later_call_gives_its_background_slot_back(self):
        for name in ["wrote nothing", "cancelled", "closed"]:
            with self.subTest(name):
                cluster = await self.cluster()
                client = cluster.client
                earlier, later, fan, detach = await self.held_follow_up(cluster)
                task = detach()
                self.assertEqual(client._background_replica_writes, {task})
                await wait_until(
                    lambda client=client, task=task: client._write_order.waiting == {task},
                    "the follow-up to wait",
                )
                self.assertEqual(client._background_replica_writes, set())
                if name == "wrote nothing":
                    later.settle(False)
                elif name == "cancelled":
                    task.cancel()
                else:
                    await asyncio.wait_for(client.close(), 5)
                    self.assertTrue(task.done())
                await asyncio.wait_for(asyncio.wait({task}), 5)
                await cluster.drained()
                self.assertEqual(
                    cluster.nodes[ADDED].store.get(fan.key),
                    b"v" if name == "wrote nothing" else None,
                )
                later.end()
                earlier.end()
                self.assertEqual(len(client._write_order), 0)

    async def test_a_follow_up_without_a_waiting_slot_is_dropped_and_counted(self):
        cluster = await self.cluster()
        earlier, later, fan, detach = await self.held_follow_up(cluster)
        with mock.patch.object(client_module, "_MAX_WAITING_FOLLOW_UPS", 0):
            await asyncio.wait_for(detach(), 5)
        await cluster.drained()
        self.assertNotIn(fan.key, cluster.nodes[ADDED].store)
        self.assertEqual(cluster.client.stats().replica_write_failures, 1)
        later.end()
        earlier.end()

    async def test_an_awaited_follow_up_does_not_wait_for_a_later_call(self):
        cluster = await self.cluster()
        earlier, later, fan, _ = await self.held_follow_up(cluster)
        await asyncio.wait_for(cluster.client._send_to_added_owners(fan, None), 2)
        self.assertNotIn(fan.key, cluster.nodes[ADDED].store)
        self.assertEqual(cluster.client.stats().replica_write_failures, 1)
        later.end()
        earlier.end()

    async def test_a_later_touch_that_keeps_the_key_does_not_stop_the_follow_up(self):
        cluster = await self.cluster()
        key = cluster.keys[0]
        await cluster.refuse_while_a_refresh_runs(lambda: cluster.client.set(key, "v"))
        await cluster.client.touch(key, 60)
        await cluster.drained()
        self.assertEqual(cluster.nodes[ADDED].store.get(key.encode()), b"v")

    async def test_a_follow_up_is_not_resent_over_a_write_that_came_in_between(self):
        cluster = await self.cluster()
        key = cluster.keys[0]
        added = cluster.nodes[ADDED]
        await cluster.refuse_while_a_refresh_runs(lambda: cluster.client.set(key, "old"))
        await wait_until(lambda: cluster.keys[2].encode() in added.store, "the first follow-up")
        added.answer_retryable()
        await wait_until(lambda: added._retryable_replies == 0, "the follow-up's first attempt")
        await cluster.client.set(key, "new")
        await cluster.drained()
        self.assertEqual(added.store.get(key.encode()), b"new")


class MidCallRefreshTests(unittest.IsolatedAsyncioTestCase):
    NAMES = ("n-one", "n-two", "n-three")

    async def asyncSetUp(self):
        self.key = "k"
        self.ranked = HashRing(list(self.NAMES)).owners(self.key.encode(), 3)

    async def cluster(self, **options) -> tuple[Cluster, list[MockNode]]:
        cluster = await Cluster().start(self.NAMES, self.NAMES, **options)
        self.addAsyncCleanup(cluster.close)
        return cluster, [cluster.nodes[name] for name in self.ranked]

    async def test_get_many_asks_the_promoted_owner(self):
        cluster, (dropped, promoted, _) = await self.cluster()
        promoted.store[self.key.encode()] = b"v"
        dropped.go_silent_after_handshake()
        call = asyncio.ensure_future(cluster.client.get_many([self.key]))
        await wait_until(lambda: dropped.multi_get_count == 1, "the read to reach the old primary")
        await cluster.refresh_to(self.ranked[1:])
        self.assertEqual(await asyncio.wait_for(call, 5), {self.key: "v"})

    async def test_get_many_asks_the_replica_of_a_failed_primary_still_listed(self):
        cluster, (dead, replica, last) = await self.cluster()
        replica.store[self.key.encode()] = b"v"
        await dead.close()
        self.assertEqual(await cluster.client.get_many([self.key]), {self.key: "v"})
        self.assertEqual(last.multi_get_count, 0)

    async def test_an_expiring_touch_reaches_the_promoted_owner(self):
        for name in ["touch", "get_and_touch"]:
            with self.subTest(name):
                cluster, (dropped, *others) = await self.cluster()
                cluster.store_everywhere(self.key, b"v")
                dropped.go_silent_after_handshake()
                with mock.patch.object(connection_module, "_REQUEST_TIMEOUT", 0.3):
                    call = asyncio.ensure_future(getattr(cluster.client, name)(self.key, 0))
                    await wait_until(lambda node=dropped: node.touches, "the old primary's touch")
                    await cluster.refresh_to(self.ranked[1:])
                    with self.assertRaises(ConnectionLostError) as raised:
                        await asyncio.wait_for(call, 5)
                self.assertIsInstance(
                    raised.exception.__cause__, connection_module._RequestTimedOutError
                )
                for node in others:
                    self.assertNotIn(self.key.encode(), node.store)

    async def test_a_delete_reaches_the_last_owner_when_both_its_primaries_are_dropped(self):
        cluster, (first, second, last) = await self.cluster()
        cluster.store_everywhere(self.key, b"v")
        first.go_silent_after_handshake()
        second.go_silent_after_handshake()
        call = asyncio.ensure_future(cluster.client.delete(self.key))
        await wait_until(lambda: first.deletes, "the delete to reach the first primary")
        await cluster.refresh_to(self.ranked[1:])
        await wait_until(lambda: second.deletes, "the retry to reach the second primary")
        await asyncio.sleep(_FORCED_REFRESH_MIN_INTERVAL + 0.05)
        await cluster.refresh_to(self.ranked[2:])
        with self.assertRaises(ConnectionError):
            await asyncio.wait_for(call, 5)
        self.assertNotIn(self.key.encode(), last.store)

    async def test_read_repair_probes_a_primary_that_joined_while_the_old_one_missed(self):
        for read in ["get_bytes", "get_with_token"]:
            with self.subTest(read):
                cluster = await Cluster().start(
                    [OLD, REFUSING, ADDED], [OLD, REFUSING], read_repair=True
                )
                self.addAsyncCleanup(cluster.close)
                key = cluster.keys[0]
                old, added = cluster.nodes[OLD], cluster.nodes[ADDED]
                added.store[key.encode()] = b"v"
                old.delay_next_get(0.3)
                call = asyncio.ensure_future(getattr(cluster.client, read)(key))
                await wait_until(lambda node=old: node.get_count == 1, "the read")
                await cluster.refresh_to([OLD, ADDED])
                value = await asyncio.wait_for(call, 5)
                self.assertIsNotNone(value)
                self.assertEqual(value if read == "get_bytes" else value[0], b"v")
                await cluster.drained()
                self.assertEqual((old.set_count, added.set_count), (0, 0))
                self.assertEqual((old.cas_set_count, added.cas_set_count), (0, 0))


if __name__ == "__main__":
    unittest.main()
