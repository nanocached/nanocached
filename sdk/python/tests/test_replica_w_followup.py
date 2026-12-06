"""Issue #2308: a replica leg that answers ``W`` sends the write to the
owners the refreshed node list adds. Issue #2332: so does one that fails
with a connection error because a refresh dropped its member (and closed
that member's connection)."""

import asyncio
import contextlib
import io
import unittest
from unittest import mock

from mock_servers import MockDiscovery, MockNode
from nanocached import NanocachedClient, ServerTooOldError, WrongNodeError
from nanocached._client import _FORCED_REFRESH_MIN_INTERVAL
from nanocached._hashring import HashRing

NAMES = [
    "5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6",
    "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47",
]
ADDED = "a9e1c3d5-2f4b-4a6c-8e0d-1b3c5d7e9f20"


def keys_with_primary_zero(count: int) -> list[str]:
    """Keys whose primary is NAMES[0] under the two-node list, so the other
    node is a replica for every one of them."""
    ring = HashRing(NAMES)
    keys: list[str] = []
    i = 0
    while len(keys) < count:
        key = f"k{i}"
        if ring.owners(key.encode(), 2)[0] == NAMES[0]:
            keys.append(key)
        i += 1
    return keys


class ReplicaWrongNodeFollowUpTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.primary = await MockNode().start()
        self.replica = await MockNode().start()
        self.discovery = await MockDiscovery(
            [(NAMES[0], self.primary.address), (NAMES[1], self.replica.address)],
            replication=2,
        ).start()
        self.extra: list[MockNode] = []
        self.client: NanocachedClient | None = None

    async def asyncTearDown(self):
        if self.client is not None:
            # Bounded: a detached leg left waiting would hang close().
            await asyncio.wait_for(self.client.close(), 5)
        await self.discovery.close()
        for node in [self.primary, self.replica, *self.extra]:
            await node.close()

    async def connect(self, **kwargs) -> NanocachedClient:
        self.client = await NanocachedClient.connect([("127.0.0.1", self.discovery.port)], **kwargs)
        # Past the minimum interval between forced refreshes, so the
        # follow-up's refresh is not folded into the bootstrap fetch.
        await asyncio.sleep(_FORCED_REFRESH_MIN_INTERVAL + 0.05)
        return self.client

    async def new_node(self) -> MockNode:
        node = await MockNode().start()
        self.extra.append(node)
        return node

    async def swap_in_added(self) -> MockNode:
        """Discovery lists a new node in place of the replica; the client
        keeps routing by the two-node list until it refreshes."""
        added = await self.new_node()
        self.discovery.nodes = [(NAMES[0], self.primary.address), (ADDED, added.address)]
        return added

    async def wait_for(self, condition, what: str) -> None:
        for _ in range(500):
            if condition():
                return
            await asyncio.sleep(0.01)
        self.fail(what)

    async def test_a_refused_set_reaches_the_owner_the_refreshed_list_adds(self):
        key = keys_with_primary_zero(1)[0]
        client = await self.connect()
        self.replica.answer_wrong_node_on_set_once()
        added = await self.swap_in_added()

        await client.set(key, "v")
        # Before set returned, not eventually.
        self.assertIn(key.encode(), added.store)
        self.assertIn(key.encode(), self.primary.store)
        self.assertNotIn(key.encode(), self.replica.store)
        self.assertEqual(client.stats().replica_write_failures, 1)

    async def test_a_refused_set_sends_nothing_more_when_the_list_is_unchanged(self):
        key = keys_with_primary_zero(1)[0]
        client = await self.connect()
        self.replica.answer_wrong_node_on_set_once()
        self.replica.answer_wrong_node_on_set_once()
        fetches = self.discovery.list_count

        await client.set(key, "v")
        self.assertEqual(self.replica.set_count, 1, "the refusing node was sent it again")
        self.assertEqual(self.discovery.list_count, fetches + 1)

    async def test_a_refused_increment_result_reaches_the_added_owner(self):
        key = keys_with_primary_zero(1)[0]
        client = await self.connect()
        self.primary.store[key.encode()] = b"1"
        self.replica.answer_wrong_node_on_set_once()
        added = await self.swap_in_added()

        self.assertEqual(await client.incr(key, 1), 2)
        self.assertEqual(added.store.get(key.encode()), b"2")

    async def test_a_refused_delete_or_conditional_write_reaches_the_added_owner(self):
        for round_ in ["delete", "put_if_absent"]:
            with self.subTest(round_):
                key = keys_with_primary_zero(2)[0 if round_ == "delete" else 1]
                client = await self.connect()
                added = await self.new_node()
                if round_ == "delete":
                    for node in [self.primary, self.replica, added]:
                        node.store[key.encode()] = b"v"
                self.replica.answer_wrong_node_once()
                self.discovery.nodes = [
                    (NAMES[0], self.primary.address),
                    (ADDED, added.address),
                ]
                if round_ == "delete":
                    self.assertTrue(await client.delete(key))
                    self.assertNotIn(key.encode(), added.store)
                else:
                    self.assertTrue(await client.put_if_absent(key, "v"))
                    self.assertIn(key.encode(), added.store)
                await client.close()
                self.client = None
                self.discovery.nodes = [
                    (NAMES[0], self.primary.address),
                    (NAMES[1], self.replica.address),
                ]

    async def test_a_refused_batched_set_reaches_the_added_owner_in_batched_frames(self):
        keys = keys_with_primary_zero(3000)
        client = await self.connect()
        self.replica.answer_wrong_node_for_keys({key.encode() for key in keys}, times=100)
        added = await self.swap_in_added()

        await client.set_many(dict.fromkeys(keys, "v"))
        for key in keys:
            self.assertIn(key.encode(), added.store, key)
        # A displaced replica refuses its whole share: the follow-up must
        # not turn that into a frame per key.
        self.assertLessEqual(added.multi_set_count, -(-len(keys) // 400))
        self.assertEqual(client.stats().replica_write_failures, len(keys))

    async def test_a_refused_batched_touch_reaches_the_added_owner(self):
        for ttl in [30, 0]:
            with self.subTest(ttl=ttl):
                keys = keys_with_primary_zero(4)
                for node in [self.primary, self.replica]:
                    for key in keys:
                        node.store[key.encode()] = b"v"
                client = await self.connect()
                self.replica.answer_wrong_node_for_keys({key.encode() for key in keys})
                added = await self.swap_in_added()

                await client.touch_many(keys, ttl)
                frames = added.multi_touch_frames
                self.assertEqual(len(frames), 1, frames)
                self.assertEqual(sorted(frames[0][1]), sorted(key.encode() for key in keys))
                self.assertEqual(frames[0][2], ttl)
                await client.close()
                self.client = None
                self.discovery.nodes = [
                    (NAMES[0], self.primary.address),
                    (NAMES[1], self.replica.address),
                ]

    async def test_a_refused_fire_and_forget_leg_follows_up_in_the_background(self):
        key = keys_with_primary_zero(1)[0]
        client = await self.connect(fire_and_forget_replicas=True)
        self.replica.answer_wrong_node_on_set_once()
        added = await self.swap_in_added()
        await client.set(key, "v")
        await self.wait_for(lambda: key.encode() in added.store, "never followed up")

    async def test_a_refused_fire_and_forget_batched_set_follows_up_in_the_background(self):
        keys = keys_with_primary_zero(500)
        client = await self.connect(fire_and_forget_replicas=True)
        self.replica.answer_wrong_node_for_keys({key.encode() for key in keys}, times=100)
        added = await self.swap_in_added()
        await client.set_many(dict.fromkeys(keys, "v"))
        await self.wait_for(
            lambda: all(key.encode() in added.store for key in keys), "never followed up"
        )

    async def test_a_set_whose_primary_and_replica_both_refuse_reaches_each_new_owner_once(self):
        # The primary's `W` reruns the write over the refreshed list, which
        # reaches the new owners itself: the replica's refusal must not
        # send it to them as well.
        key = keys_with_primary_zero(1)[0]
        client = await self.connect()
        self.primary.answer_wrong_node_on_set_once()
        self.replica.answer_wrong_node_on_set_once()
        first, second = await self.new_node(), await self.new_node()
        self.discovery.nodes = [("new-one", first.address), ("new-two", second.address)]

        await client.set(key, "v")
        for node in [first, second]:
            self.assertIn(key.encode(), node.store)
            self.assertEqual(node.set_count, 1)

    async def test_a_batched_set_whose_primary_and_replica_both_refuse_reaches_each_new_owner_once(
        self,
    ):
        keys = keys_with_primary_zero(20)
        client = await self.connect()
        for node in [self.primary, self.replica]:
            node.answer_wrong_node_for_keys({key.encode() for key in keys})
        first, second = await self.new_node(), await self.new_node()
        self.discovery.nodes = [("new-one", first.address), ("new-two", second.address)]

        await client.set_many(dict.fromkeys(keys, "v"))
        for node in [first, second]:
            for key in keys:
                self.assertIn(key.encode(), node.store, key)
            self.assertEqual(node.multi_set_count, 1)

    async def drain(self, client: NanocachedClient) -> None:
        for _ in range(500):
            if not client._background_replica_writes:
                return
            await asyncio.sleep(0.01)
        self.fail("detached legs never finished")

    async def test_a_fire_and_forget_write_whose_primary_also_refuses_reaches_new_owners_once(
        self,
    ):
        # The detached leg's follow-up waits for the primary: it failed,
        # and the retry over the refreshed list reaches the new owners.
        key = keys_with_primary_zero(1)[0]
        client = await self.connect(fire_and_forget_replicas=True)
        self.primary.answer_wrong_node_on_set_once()
        self.replica.answer_wrong_node_on_set_once()
        first, second = await self.new_node(), await self.new_node()
        self.discovery.nodes = [("new-one", first.address), ("new-two", second.address)]

        await client.set(key, "v")
        await self.drain(client)
        for node in [first, second]:
            self.assertIn(key.encode(), node.store)
            self.assertEqual(node.set_count, 1)

    async def test_a_fire_and_forget_batch_whose_primary_also_refuses_reaches_new_owners_once(
        self,
    ):
        keys = keys_with_primary_zero(20)
        client = await self.connect(fire_and_forget_replicas=True)
        for node in [self.primary, self.replica]:
            node.answer_wrong_node_for_keys({key.encode() for key in keys})
        first, second = await self.new_node(), await self.new_node()
        self.discovery.nodes = [("new-one", first.address), ("new-two", second.address)]

        await client.set_many(dict.fromkeys(keys, "v"))
        await self.drain(client)
        for node in [first, second]:
            for key in keys:
                self.assertIn(key.encode(), node.store, key)
            self.assertEqual(node.multi_set_count, 1)

    async def test_a_cancelled_write_does_not_leave_a_detached_follow_up_waiting(self):
        # The detached leg waits for the primary's outcome; a caller that
        # gives up must still settle it, or close() would wait for ever.
        key = keys_with_primary_zero(1)[0]
        client = await self.connect(fire_and_forget_replicas=True)
        self.primary.delay_sets(1.0)
        self.replica.answer_wrong_node_on_set_once()
        with self.assertRaises(TimeoutError):
            await asyncio.wait_for(client.set(key, "v"), 0.2)
        await self.drain(client)
        await asyncio.wait_for(client.close(), 5)
        self.client = None

    async def test_an_unexpected_error_in_a_follow_up_does_not_fail_the_write(self):
        key = keys_with_primary_zero(1)[0]
        client = await self.connect()
        self.replica.answer_wrong_node_on_set_once()
        added = await self.swap_in_added()
        member_connection = client._member_connection

        async def broken(name: str):
            if name == ADDED:
                raise RuntimeError("a bug")
            return await member_connection(name)

        stderr = io.StringIO()
        with (
            mock.patch.object(client, "_member_connection", broken),
            contextlib.redirect_stderr(stderr),
        ):
            await client.set(key, "v")
        self.assertIn("a bug", stderr.getvalue())
        self.assertIn(key.encode(), self.primary.store)
        self.assertNotIn(key.encode(), added.store)

    # Issue #2332: a leg failed by the refresh that dropped its member.

    async def drop_the_replica_mid_leg(self, client, arrived) -> None:
        """The replica has taken the leg's frame and does not answer;
        discovery has replaced it. A forced refresh installs the new list
        and closes the replica's connection, failing the leg."""
        await self.wait_for(arrived, "the replica leg never reached the replica")
        await client._maybe_refresh(force=True)

    async def test_a_set_whose_replica_is_dropped_mid_leg_reaches_the_added_owner(self):
        key = keys_with_primary_zero(1)[0]
        client = await self.connect()
        self.replica.delay_sets(30)
        added = await self.swap_in_added()

        call = asyncio.ensure_future(client.set(key, "v"))
        await self.drop_the_replica_mid_leg(client, lambda: self.replica.set_count >= 1)
        await asyncio.wait_for(call, 5)
        self.assertIn(key.encode(), added.store)
        self.assertIn(key.encode(), self.primary.store)
        self.assertEqual(client.stats().replica_write_failures, 1)

    async def test_a_delete_whose_replica_is_dropped_mid_leg_reaches_the_added_owner(self):
        key = keys_with_primary_zero(1)[0]
        client = await self.connect()
        added = await self.new_node()
        for node in [self.primary, self.replica, added]:
            node.store[key.encode()] = b"v"
        self.replica.go_silent_after_handshake()
        self.discovery.nodes = [(NAMES[0], self.primary.address), (ADDED, added.address)]

        call = asyncio.ensure_future(client.delete(key))
        await self.drop_the_replica_mid_leg(client, lambda: len(self.replica.deletes) >= 1)
        self.assertTrue(await asyncio.wait_for(call, 5))
        self.assertNotIn(key.encode(), added.store)
        self.assertNotIn(key.encode(), self.primary.store)

    async def test_a_fire_and_forget_leg_dropped_mid_leg_follows_up_in_the_background(self):
        key = keys_with_primary_zero(1)[0]
        client = await self.connect(fire_and_forget_replicas=True)
        self.replica.delay_sets(30)
        added = await self.swap_in_added()

        await asyncio.wait_for(client.set(key, "v"), 5)
        await self.drop_the_replica_mid_leg(client, lambda: self.replica.set_count >= 1)
        await self.wait_for(
            lambda: key.encode() in added.store, "no follow-up reached the added owner"
        )

    async def test_a_batched_set_whose_replica_is_dropped_mid_leg_reaches_the_added_owner(self):
        # More than one `o` chunk (400 keys): the chunks after the one in
        # flight never leave, and are followed up too.
        keys = keys_with_primary_zero(500)
        client = await self.connect()
        self.replica.go_silent_after_handshake()
        added = await self.swap_in_added()

        call = asyncio.ensure_future(client.set_many(dict.fromkeys(keys, "v")))
        await self.drop_the_replica_mid_leg(client, lambda: self.replica.multi_set_count >= 1)
        await asyncio.wait_for(call, 5)
        for key in keys:
            self.assertIn(key.encode(), added.store, key)

    async def test_a_batched_touch_whose_replica_is_dropped_mid_leg_reaches_the_added_owner(self):
        for ttl in [30, 0]:
            with self.subTest(ttl=ttl):
                keys = keys_with_primary_zero(4)
                for node in [self.primary, self.replica]:
                    for key in keys:
                        node.store[key.encode()] = b"v"
                client = await self.connect()
                self.replica.hold_touch_replies()
                added = await self.swap_in_added()

                call = asyncio.ensure_future(client.touch_many(keys, ttl))
                await self.drop_the_replica_mid_leg(
                    client, lambda: len(self.replica.multi_touch_frames) >= 1
                )
                await asyncio.wait_for(call, 5)
                frames = added.multi_touch_frames
                self.assertEqual(len(frames), 1, frames)
                self.assertEqual(sorted(frames[0][1]), sorted(key.encode() for key in keys))
                self.assertEqual(frames[0][2], ttl)
                await client.close()
                self.client = None
                self.replica.multi_touch_frames.clear()
                self.discovery.nodes = [
                    (NAMES[0], self.primary.address),
                    (NAMES[1], self.replica.address),
                ]

    async def test_a_leg_whose_connection_drops_while_its_member_stays_listed_is_not_followed_up(
        self,
    ):
        key = keys_with_primary_zero(1)[0]
        client = await self.connect()
        self.replica.delay_sets(30)
        fetches = self.discovery.list_count

        call = asyncio.ensure_future(client.set(key, "v"))
        await self.wait_for(lambda: self.replica.set_count >= 1, "the replica leg never arrived")
        self.replica.drop_connections()
        await asyncio.wait_for(call, 5)
        self.assertEqual(client.stats().replica_write_failures, 1)
        self.assertEqual(
            self.discovery.list_count, fetches, "a still-listed member was followed up"
        )

    # Issue #2342: close() does not wait out the primary's request timeout
    # for a detached follow-up still waiting on the primary's answer.

    async def assert_close_is_prompt(self, client, call) -> None:
        started = asyncio.get_running_loop().time()
        await asyncio.wait_for(client.close(), 5)
        self.client = None
        self.assertLess(asyncio.get_running_loop().time() - started, 2)
        with contextlib.suppress(Exception):
            await asyncio.wait_for(call, 5)

    async def test_close_does_not_wait_for_a_silent_primary_behind_a_refused_detached_leg(self):
        key = keys_with_primary_zero(1)[0]
        client = await self.connect(fire_and_forget_replicas=True)
        self.primary.go_silent_after_handshake()
        self.replica.answer_wrong_node_on_set_once()
        added = await self.swap_in_added()

        call = asyncio.ensure_future(client.set(key, "v"))
        await self.wait_for(lambda: self.replica.set_count >= 1, "the replica leg never arrived")
        # The refused leg has had its answer before close() starts.
        await asyncio.sleep(0.05)
        await self.assert_close_is_prompt(client, call)
        self.assertNotIn(key.encode(), added.store, "a closing client followed up")

    async def test_close_does_not_wait_for_a_silent_primary_behind_a_refused_detached_batch_leg(
        self,
    ):
        keys = keys_with_primary_zero(5)
        for op in ["set_many", "touch_many"]:
            with self.subTest(op):
                client = await self.connect(fire_and_forget_replicas=True)
                for key in keys:
                    for node in [self.primary, self.replica]:
                        node.store[key.encode()] = b"v"
                self.primary.go_silent_after_handshake()
                self.replica.answer_wrong_node_for_keys({key.encode() for key in keys})
                added = await self.swap_in_added()

                if op == "set_many":
                    call = asyncio.ensure_future(client.set_many(dict.fromkeys(keys, "v")))
                    arrived = lambda: self.replica.multi_set_count >= 1  # noqa: E731
                else:
                    call = asyncio.ensure_future(client.touch_many(keys, 30))
                    arrived = lambda: len(self.replica.multi_touch_frames) >= 1  # noqa: E731
                await self.wait_for(arrived, "the replica leg never arrived")
                # The refused leg has had its answer before close() starts.
                await asyncio.sleep(0.05)
                await self.assert_close_is_prompt(client, call)
                self.assertEqual(added.multi_set_count + len(added.multi_touch_frames), 0)
                self.primary._silent = False
                self.discovery.nodes = [
                    (NAMES[0], self.primary.address),
                    (NAMES[1], self.replica.address),
                ]

    # Issue #2343: a batch follows up only the keys whose primary answered,
    # and nothing once the call was cancelled.

    async def test_a_cancelled_batch_does_not_follow_up_from_its_detached_legs(self):
        keys = keys_with_primary_zero(5)
        for op in ["set_many", "touch_many"]:
            with self.subTest(op):
                client = await self.connect(fire_and_forget_replicas=True)
                for key in keys:
                    for node in [self.primary, self.replica]:
                        node.store[key.encode()] = b"v"
                self.primary.go_silent_after_handshake()
                self.replica.answer_wrong_node_for_keys({key.encode() for key in keys})
                added = await self.swap_in_added()

                if op == "set_many":
                    call = asyncio.ensure_future(client.set_many(dict.fromkeys(keys, "v")))
                    arrived = lambda: self.replica.multi_set_count >= 1  # noqa: E731
                else:
                    call = asyncio.ensure_future(client.touch_many(keys, 30))
                    arrived = lambda: len(self.replica.multi_touch_frames) >= 1  # noqa: E731
                await self.wait_for(arrived, "the replica leg never arrived")
                await asyncio.sleep(0.05)
                call.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await call
                # Past the forced refresh a follow-up would run first.
                await asyncio.sleep(_FORCED_REFRESH_MIN_INTERVAL + 0.3)
                self.assertEqual(
                    added.multi_set_count + len(added.multi_touch_frames),
                    0,
                    "a cancelled batch followed up",
                )
                await asyncio.wait_for(client.close(), 5)
                self.client = None
                self.primary._silent = False
                self.discovery.nodes = [
                    (NAMES[0], self.primary.address),
                    (NAMES[1], self.replica.address),
                ]

    async def test_a_batch_follows_up_only_the_keys_whose_primary_stored_them(self):
        # Keys whose primary stays NAMES[0] after the swap, so the retry
        # pass asks the same refusing primary.
        after = HashRing([NAMES[0], ADDED])
        keys = [
            key
            for key in keys_with_primary_zero(40)
            if after.owners(key.encode(), 2)[0] == NAMES[0]
        ][:6]
        self.assertEqual(len(keys), 6)
        failed = {key.encode() for key in keys[:3]}
        client = await self.connect()
        # The primary refuses half the keys on both passes; the replica
        # refuses every key.
        self.primary.answer_wrong_node_for_keys(failed, times=2)
        self.replica.answer_wrong_node_for_keys({key.encode() for key in keys}, times=100)
        await self.swap_in_added()
        followed: list[set[bytes]] = []
        send = client._send_set_keys_to_added_owners

        async def record(namespace, refused, key_bytes_list, *rest):
            followed.append({key_bytes_list[idx] for idx in refused})
            await send(namespace, refused, key_bytes_list, *rest)

        with (
            mock.patch.object(client, "_send_set_keys_to_added_owners", record),
            self.assertRaises(WrongNodeError),
        ):
            await client.set_many(dict.fromkeys(keys, "v"))
        sent = set().union(*followed) if followed else set()
        self.assertFalse(sent & failed, "a key whose primary failed was followed up")
        self.assertEqual(sent, {key.encode() for key in keys[3:]})

    async def test_a_batched_touch_whose_primary_answered_en_is_not_followed_up(self):
        keys = keys_with_primary_zero(3)
        for node in [self.primary, self.replica]:
            for key in keys:
                node.store[key.encode()] = b"v"
        client = await self.connect()
        self.primary.legacy_without_multi_touch = True
        self.replica.answer_wrong_node_for_keys({key.encode() for key in keys})
        added = await self.swap_in_added()
        followed: list[list[int]] = []
        send = client._send_touch_keys_to_added_owners

        async def record(namespace, refused, *rest):
            followed.append(list(refused))
            await send(namespace, refused, *rest)

        with (
            mock.patch.object(client, "_send_touch_keys_to_added_owners", record),
            self.assertRaises(ServerTooOldError),
        ):
            await client.touch_many(keys, 30)
        self.assertEqual([idx for call in followed for idx in call], [])
        self.assertEqual(added.multi_touch_frames, [])

    async def test_an_expiring_batched_touch_whose_primary_reply_was_lost_is_followed_up(self):
        # The primary may have expired the keys, so the other owners are
        # expired too; a refusing replica's share goes to the added owner.
        keys = keys_with_primary_zero(3)
        for node in [self.primary, self.replica]:
            for key in keys:
                node.store[key.encode()] = b"v"
        client = await self.connect()
        self.primary.fail_multi_touch_after(0)
        self.replica.answer_wrong_node_for_keys({key.encode() for key in keys})
        added = await self.swap_in_added()

        with self.assertRaises(ConnectionError):
            await client.touch_many(keys, 0)
        frames = added.multi_touch_frames
        self.assertEqual(len(frames), 1, frames)
        self.assertEqual(sorted(frames[0][1]), sorted(key.encode() for key in keys))
        self.assertEqual(frames[0][2], 0)


class ReplicationThreeFollowUpTests(unittest.IsolatedAsyncioTestCase):
    async def test_two_refusing_fire_and_forget_replicas_send_to_the_added_owner_once(self):
        names = ["n-one", "n-two", "n-three"]
        nodes = {name: await MockNode().start() for name in names}
        added = await MockNode().start()
        discovery = await MockDiscovery(
            [(name, node.address) for name, node in nodes.items()], replication=3
        ).start()
        client = await NanocachedClient.connect(
            [("127.0.0.1", discovery.port)], fire_and_forget_replicas=True
        )
        try:
            await asyncio.sleep(_FORCED_REFRESH_MIN_INTERVAL + 0.05)
            key = "shared-key"
            owners = HashRing(names).owners(key.encode(), 3)
            for replica in owners[1:]:
                nodes[replica].answer_wrong_node_on_set_once()
            discovery.nodes = [
                *((name, nodes[name].address) for name in owners[:2]),
                (ADDED, added.address),
            ]
            await client.set(key, "v")
            # Until every detached leg, follow-ups included, has finished:
            # the second follow-up waits out the minimum interval between
            # forced refreshes first.
            for _ in range(500):
                if not client._background_replica_writes:
                    break
                await asyncio.sleep(0.01)
            self.assertFalse(client._background_replica_writes)
            self.assertIn(key.encode(), added.store)
            self.assertEqual(added.set_count, 1)
        finally:
            await client.close()
            await discovery.close()
            for node in [*nodes.values(), added]:
                await node.close()


if __name__ == "__main__":
    unittest.main()
