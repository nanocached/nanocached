// Issue #2308: a replica leg that answers `W` refreshes the node list once
// and sends the write to the owners the refreshed list adds. Issue #2332:
// so does one that fails with a connection error because a refresh dropped
// its member (and closed that member's connection).
import { afterEach, beforeEach, describe, it, mock } from "node:test";
import assert from "node:assert/strict";
import v8 from "node:v8";
import { runInNewContext } from "node:vm";
import { NanocachedClient, ServerTooOldError, WrongNodeError } from "../src/index.js";
import { HashRing } from "../src/hashRing.js";
import { startMockDiscovery, startMockNode, type MockDiscovery, type MockNode } from "./mockServers.js";

const NAMES = ["5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6", "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47"];
const ADDED = "a9e1c3d5-2f4b-4a6c-8e0d-1b3c5d7e9f20";

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function waitFor(condition: () => boolean, what: string): Promise<void> {
  for (let i = 0; i < 500; i++) {
    if (condition()) return;
    await delay(10);
  }
  throw new Error(`timed out waiting for ${what}`);
}

/** Keys whose primary is NAMES[0] under the two-node list, so NAMES[1] is a
 * replica for every one of them. */
function keysWithPrimaryZero(count: number): string[] {
  const ring = new HashRing(NAMES);
  const keys: string[] = [];
  for (let i = 0; keys.length < count; i++) {
    const key = `k${i}`;
    if (ring.owners(Buffer.from(key), 2)[0] === NAMES[0]) keys.push(key);
  }
  return keys;
}

/** Waits for every background replica write of `client`, follow-ups
 * included, bounded. */
async function drainBackground(client: NanocachedClient): Promise<void> {
  const writes = (client as unknown as { backgroundReplicaWrites: Set<Promise<void>> }).backgroundReplicaWrites;
  const drain = (async () => {
    while (writes.size > 0) await Promise.allSettled(writes);
  })();
  await within(drain, "the background writes' drain");
}

/** `promise`, failing the test if it has not settled in 5 s. */
async function within<T>(promise: Promise<T>, what: string): Promise<T> {
  let timer: NodeJS.Timeout | undefined;
  try {
    return await Promise.race([
      promise,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error(`${what} did not settle in 5 s`)), 5000);
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

function livePromises(): number {
  v8.setFlagsFromString("--expose-gc");
  const collectGarbage = runInNewContext("gc") as () => void;
  collectGarbage();
  return v8.queryObjects(Promise, { format: "count" });
}

async function closeBounded(client: NanocachedClient): Promise<void> {
  await Promise.race([client.close(), delay(5000).then(() => Promise.reject(new Error("close() did not return in 5 s")))]);
}

describe("a replica's W sends the write to the owner the refreshed list adds (issue #2308)", () => {
  let primary: MockNode;
  let replica: MockNode;
  let discovery: MockDiscovery;
  const extra: MockNode[] = [];
  const clients: NanocachedClient[] = [];

  beforeEach(async () => {
    [primary, replica] = await Promise.all([startMockNode(), startMockNode()]);
    discovery = await startMockDiscovery(
      [
        { name: NAMES[0], address: primary.address },
        { name: NAMES[1], address: replica.address },
      ],
      { replication: 2 },
    );
  });

  afterEach(async () => {
    for (const client of clients.splice(0)) if (!client.isClosed()) await closeBounded(client);
    await Promise.all([discovery.close(), primary.close(), replica.close(), ...extra.splice(0).map((node) => node.close())]);
  });

  async function connect(fireAndForgetReplicas = false): Promise<NanocachedClient> {
    const client = await NanocachedClient.connect({
      addresses: [{ host: "127.0.0.1", port: discovery.port }],
      fireAndForgetReplicas,
    });
    clients.push(client);
    // Past the minimum interval between forced refreshes, so the follow-up's
    // refresh is not folded into the bootstrap fetch.
    await delay(250);
    return client;
  }

  /** Lists a new node in place of the replica. The client keeps routing by
   * the two-node list until it refreshes. */
  async function swapInAdded(): Promise<MockNode> {
    const added = await startMockNode();
    extra.push(added);
    discovery.setNodes([
      { name: NAMES[0], address: primary.address },
      { name: ADDED, address: added.address },
    ]);
    return added;
  }

  /** Lists two new nodes in place of both, so both owners of every key change. */
  async function swapInTwoNew(): Promise<[MockNode, MockNode]> {
    const [first, second] = await Promise.all([startMockNode(), startMockNode()]);
    extra.push(first, second);
    discovery.setNodes([
      { name: "new-one", address: first.address },
      { name: "new-two", address: second.address },
    ]);
    return [first, second];
  }

  it("a refused set reaches the added owner before the call returns", async () => {
    const [key] = keysWithPrimaryZero(1);
    const client = await connect();
    replica.answerWrongNodeOnSetOnce();
    const added = await swapInAdded();

    await client.set(key, "v");
    assert.equal(added.store.get(key)?.toString(), "v");
    assert.ok(primary.store.has(key));
    assert.ok(!replica.store.has(key));
    assert.equal(client.stats().replicaWriteFailures, 1);
  });

  it("sends nothing more when the refreshed list is unchanged, for one node-list fetch", async () => {
    const [key] = keysWithPrimaryZero(1);
    const client = await connect();
    replica.answerWrongNodeOnSetOnce();
    const fetches = discovery.listCount();

    await client.set(key, "v");
    assert.equal(discovery.listCount(), fetches + 1);
    assert.equal(replica.setCount(), 1);
    assert.equal(primary.setCount(), 1);
    assert.equal(client.stats().replicaWriteFailures, 1);
  });

  it("an increment's replicated result reaches the added owner", async () => {
    const [key] = keysWithPrimaryZero(1);
    const client = await connect();
    await client.set(key, "41");
    replica.answerWrongNodeOnSetOnce();
    const added = await swapInAdded();

    assert.equal(await client.incr(key), 42);
    assert.equal(added.store.get(key)?.toString(), "42");
  });

  it("a delete reaches the added owner", async () => {
    const [key] = keysWithPrimaryZero(1);
    const client = await connect();
    await client.set(key, "v");
    replica.answerWrongNodeOnce();
    const added = await swapInAdded();
    added.store.set(key, Buffer.from("stale"));

    assert.equal(await client.delete(key), true);
    assert.ok(!added.store.has(key), "the added owner kept the deleted key");
  });

  it("a conditional write's result reaches the added owner", async () => {
    const [key] = keysWithPrimaryZero(1);
    const client = await connect();
    replica.answerWrongNodeOnSetOnce();
    const added = await swapInAdded();

    assert.equal(await client.putIfAbsent(key, "v"), true);
    assert.equal(added.store.get(key)?.toString(), "v");
  });

  it("a refused batched set reaches the added owner in batched frames", async () => {
    const keys = keysWithPrimaryZero(3000);
    const client = await connect();
    replica.answerMultiWrongNodeFrames(1000);
    const added = await swapInAdded();

    await client.setMany(Object.fromEntries(keys.map((key) => [key, "v"])));
    for (const key of keys) assert.ok(added.store.has(key), `${key} missing on the added owner`);
    assert.ok(
      added.multiSetCount() <= replica.multiSetCount(),
      `${added.multiSetCount()} o frames for the added owner, the batch's own chunking took ${replica.multiSetCount()}`,
    );
    assert.equal(added.setCount(), 0);
  });

  it("a refused batched touch reaches the added owner", async () => {
    const keys = keysWithPrimaryZero(20);
    const client = await connect();
    await client.setMany(Object.fromEntries(keys.map((key) => [key, "v"])));
    replica.answerMultiWrongNodeFrames(1);
    const added = await swapInAdded();

    await client.touchMany(keys, 30);
    const frames = added.multiTouchFrames();
    assert.equal(frames.length, 1);
    assert.deepEqual([...frames[0].keys].sort(), [...keys].sort());
    assert.equal(frames[0].ttl, 30);
  });

  it("a refused expiring batched touch expires the keys on the added owner", async () => {
    const keys = keysWithPrimaryZero(20);
    const client = await connect();
    await client.setMany(Object.fromEntries(keys.map((key) => [key, "v"])));
    replica.answerMultiWrongNodeFrames(1);
    const added = await swapInAdded();

    await client.touchMany(keys, 0);
    const frames = added.multiTouchFrames();
    assert.equal(frames.length, 1);
    assert.deepEqual([...frames[0].keys].sort(), [...keys].sort());
    assert.equal(frames[0].ttl, 0);
  });

  it("a refused fire-and-forget leg follows up in the background", async () => {
    const [key] = keysWithPrimaryZero(1);
    const client = await connect(true);
    replica.answerWrongNodeOnSetOnce();
    const added = await swapInAdded();

    await client.set(key, "v");
    await waitFor(() => added.store.has(key), "the detached leg's follow-up");
  });

  it("refused fire-and-forget legs retain nothing once they have followed up (issue #2734)", async () => {
    const [key] = keysWithPrimaryZero(1);
    const client = await connect(true);
    const refusedSets = async (count: number): Promise<void> => {
      for (let i = 0; i < count; i++) {
        replica.answerWrongNodeOnSetOnce();
        await client.set(key, "v");
        await drainBackground(client);
      }
    };
    await refusedSets(50);
    const before = livePromises();

    await refusedSets(200);
    const grown = livePromises() - before;
    assert.ok(grown < 100, `200 refused legs left ${grown} more promises alive`);
    assert.equal(client.stats().replicaWriteFailures, 250);
  });

  it("a refused fire-and-forget batched set follows up in the background", async () => {
    const keys = keysWithPrimaryZero(500);
    const client = await connect(true);
    replica.answerMultiWrongNodeFrames(100);
    const added = await swapInAdded();

    await client.setMany(Object.fromEntries(keys.map((key) => [key, "v"])));
    await waitFor(() => keys.every((key) => added.store.has(key)), "the detached legs' follow-ups");
  });

  it("a fire-and-forget follow-up routes by its own copy of a key the caller reuses", async () => {
    // Three nodes after the swap, so a key's owners depend on its bytes: the
    // caller overwrites its key buffer once set() has returned, and the
    // detached follow-up must still route the key it sent.
    const other = await startMockNode();
    extra.push(other);
    const newRing = new HashRing([NAMES[0], ADDED, "other"]);
    const candidates = Array.from({ length: 1000 }, (_, i) => `key-${String(i).padStart(4, "0")}`);
    const key = candidates.find((candidate) => newRing.owners(Buffer.from(candidate), 2).includes(ADDED))!;
    const reused = candidates.find((candidate) => !newRing.owners(Buffer.from(candidate), 2).includes(ADDED))!;
    const client = await connect(true);
    replica.answerWrongNodeOnSetOnce();
    const added = await startMockNode();
    extra.push(added);
    discovery.setNodes([
      { name: NAMES[0], address: primary.address },
      { name: ADDED, address: added.address },
      { name: "other", address: other.address },
    ]);

    const buffer = Buffer.from(key);
    await client.set(buffer, "v");
    buffer.write(reused);
    await drainBackground(client);
    assert.equal(added.store.get(key)?.toString(), "v");
  });

  it("a set whose primary and replica both refuse reaches each new owner once", async () => {
    // The primary's `W` reruns the write over the refreshed list, which
    // reaches the new owners itself: the replica's refusal must not send it
    // to them as well.
    const [key] = keysWithPrimaryZero(1);
    const client = await connect();
    primary.answerWrongNodeOnSetOnce();
    replica.answerWrongNodeOnSetOnce();
    const newOwners = await swapInTwoNew();

    await client.set(key, "v");
    for (const node of newOwners) {
      assert.ok(node.store.has(key));
      assert.equal(node.setCount(), 1);
    }
  });

  it("a batched set whose primary and replica both refuse reaches each new owner once", async () => {
    const keys = keysWithPrimaryZero(20);
    const client = await connect();
    primary.answerMultiWrongNodeFrames(1);
    replica.answerMultiWrongNodeFrames(1);
    const newOwners = await swapInTwoNew();

    await client.setMany(Object.fromEntries(keys.map((key) => [key, "v"])));
    for (const node of newOwners) {
      for (const key of keys) assert.ok(node.store.has(key), `${key} missing on a new owner`);
      assert.equal(node.multiSetCount(), 1);
    }
  });

  it("a fire-and-forget set whose primary and replica both refuse reaches each new owner once", async () => {
    // The detached leg waits for the primary's outcome and does not follow
    // up after a failed one.
    const [key] = keysWithPrimaryZero(1);
    const client = await connect(true);
    primary.answerWrongNodeOnSetOnce();
    replica.answerWrongNodeOnSetOnce();
    const newOwners = await swapInTwoNew();

    await client.set(key, "v");
    await drainBackground(client);
    // Past the forced-refresh interval a follow-up would wait out.
    await delay(300);
    for (const node of newOwners) {
      assert.ok(node.store.has(key));
      assert.equal(node.setCount(), 1);
    }
  });

  it("a fire-and-forget batched set whose primary and replica both refuse reaches each new owner once", async () => {
    // The detached leg follows up only after the passes, so its claim sees
    // what the retry pass sent.
    const keys = keysWithPrimaryZero(20);
    const client = await connect(true);
    primary.answerMultiWrongNodeFrames(1);
    replica.answerMultiWrongNodeFrames(1);
    // The replica's refusal arrives first, so a leg that did not wait would
    // claim the new owners before the retry pass.
    primary.delayMultiSets(300);
    const newOwners = await swapInTwoNew();

    await client.setMany(Object.fromEntries(keys.map((key) => [key, "v"])));
    await drainBackground(client);
    await delay(300);
    for (const node of newOwners) {
      for (const key of keys) assert.ok(node.store.has(key), `${key} missing on a new owner`);
      assert.equal(node.multiSetCount(), 1);
    }
  });

  // Issue #2332: a leg failed by the refresh that dropped its member.

  /** The replica has taken the leg's frame and does not answer; discovery
   * has replaced it. A forced refresh installs the new list and closes the
   * replica's connection, failing the leg. */
  async function dropTheReplicaMidLeg(client: NanocachedClient, arrived: () => boolean): Promise<void> {
    await waitFor(arrived, "the replica leg to reach the replica");
    const fetches = discovery.listCount();
    const internals = client as unknown as { maybeRefreshNodeList: (options: { force: boolean }) => Promise<void> };
    await within(internals.maybeRefreshNodeList({ force: true }), "the forced refresh");
    assert.equal(discovery.listCount(), fetches + 1, "the forced refresh did not fetch the node list");
  }

  it("a set whose replica is dropped mid-leg reaches the added owner before the call returns", async () => {
    const [key] = keysWithPrimaryZero(1);
    const client = await connect();
    replica.goSilentAfterHandshake();
    const added = await swapInAdded();

    const call = client.set(key, "v");
    await dropTheReplicaMidLeg(client, () => replica.setCount() >= 1);
    await within(call, "set");
    assert.equal(added.store.get(key)?.toString(), "v");
    assert.ok(primary.store.has(key));
    assert.equal(client.stats().replicaWriteFailures, 1);
  });

  it("a delete whose replica is dropped mid-leg reaches the added owner", async () => {
    const [key] = keysWithPrimaryZero(1);
    const client = await connect();
    const added = await startMockNode();
    extra.push(added);
    for (const node of [primary, replica, added]) node.store.set(key, Buffer.from("v"));
    replica.goSilentAfterHandshake();
    discovery.setNodes([
      { name: NAMES[0], address: primary.address },
      { name: ADDED, address: added.address },
    ]);

    const call = client.delete(key);
    // A silent node does not count the delete; the command is recorded first.
    await dropTheReplicaMidLeg(client, () => replica.lastCommand() === "D");
    assert.equal(await within(call, "delete"), true);
    assert.ok(!added.store.has(key), "the added owner kept the deleted key");
    assert.ok(!primary.store.has(key));
  });

  it("a fire-and-forget leg dropped mid-leg follows up in the background", async () => {
    const [key] = keysWithPrimaryZero(1);
    const client = await connect(true);
    replica.goSilentAfterHandshake();
    const added = await swapInAdded();

    await within(client.set(key, "v"), "set");
    await dropTheReplicaMidLeg(client, () => replica.setCount() >= 1);
    await waitFor(() => added.store.has(key), "the detached leg's follow-up");
  });

  it("a batched set whose replica is dropped mid-leg reaches the added owner", async () => {
    const keys = keysWithPrimaryZero(50);
    const client = await connect();
    replica.goSilentAfterHandshake();
    const added = await swapInAdded();

    const call = client.setMany(Object.fromEntries(keys.map((key) => [key, "v"])));
    await dropTheReplicaMidLeg(client, () => replica.multiSetCount() >= 1);
    await within(call, "setMany");
    for (const key of keys) assert.ok(added.store.has(key), `${key} missing on the added owner`);
  });

  for (const ttl of [30, 0]) {
    it(`a batched touch (ttl ${ttl}) whose replica is dropped mid-leg reaches the added owner`, async () => {
      const keys = keysWithPrimaryZero(4);
      for (const node of [primary, replica]) for (const key of keys) node.store.set(key, Buffer.from("v"));
      const client = await connect();
      replica.goSilentAfterHandshake();
      const added = await swapInAdded();

      const call = client.touchMany(keys, ttl);
      await dropTheReplicaMidLeg(client, () => replica.multiTouchFrames().length >= 1);
      await within(call, "touchMany");
      const frames = added.multiTouchFrames();
      assert.equal(frames.length, 1);
      assert.deepEqual([...frames[0].keys].sort(), [...keys].sort());
      assert.equal(frames[0].ttl, ttl);
    });
  }

  it("a leg whose connection drops while its member stays listed is not followed up", async () => {
    const [key] = keysWithPrimaryZero(1);
    const client = await connect();
    replica.goSilentAfterHandshake();
    const fetches = discovery.listCount();

    const call = client.set(key, "v");
    await waitFor(() => replica.setCount() >= 1, "the replica leg to reach the replica");
    replica.dropConnections();
    await within(call, "set");
    assert.equal(client.stats().replicaWriteFailures, 1);
    assert.equal(discovery.listCount(), fetches, "a still-listed member was followed up");
  });

  // Issue #2342: close() does not wait out the primary's request timeout
  // for a detached follow-up still waiting on the primary's answer.

  async function assertCloseIsPrompt(client: NanocachedClient, call: Promise<unknown>): Promise<void> {
    const started = performance.now();
    await closeBounded(client);
    const elapsed = performance.now() - started;
    assert.ok(elapsed < 2000, `close() took ${Math.round(elapsed)} ms`);
    await within(
      call.then(
        () => {},
        () => {},
      ),
      "the call in flight",
    );
  }

  it("close() does not wait for a silent primary behind a refused fire-and-forget leg", async () => {
    const [key] = keysWithPrimaryZero(1);
    const client = await connect(true);
    primary.goSilentAfterHandshake();
    replica.answerWrongNodeOnSetOnce();
    const added = await swapInAdded();

    const call = client.set(key, "v");
    await waitFor(() => replica.setCount() >= 1, "the replica leg to reach the replica");
    // The refused leg has had its answer before close() starts.
    await delay(50);
    await assertCloseIsPrompt(client, call);
    assert.ok(!added.store.has(key), "a closing client followed up");
    assert.equal(added.setCount(), 0);
  });

  for (const op of ["setMany", "touchMany"] as const) {
    it(`close() does not wait for a silent primary behind a refused fire-and-forget ${op} leg`, async () => {
      const keys = keysWithPrimaryZero(5);
      const client = await connect(true);
      for (const node of [primary, replica]) for (const key of keys) node.store.set(key, Buffer.from("v"));
      primary.goSilentAfterHandshake();
      replica.answerMultiWrongNodeFrames(1);
      const added = await swapInAdded();

      let call: Promise<unknown>;
      let arrived: () => boolean;
      if (op === "setMany") {
        call = client.setMany(Object.fromEntries(keys.map((key) => [key, "v"])));
        arrived = () => replica.multiSetCount() >= 1;
      } else {
        call = client.touchMany(keys, 30);
        arrived = () => replica.multiTouchFrames().length >= 1;
      }
      await waitFor(arrived, "the replica leg to reach the replica");
      // The refused leg has had its answer before close() starts.
      await delay(50);
      await assertCloseIsPrompt(client, call);
      assert.equal(added.multiSetCount() + added.multiTouchFrames().length + added.setCount(), 0, "a closing client followed up");
    });
  }

  // A batch follows up only the keys whose primary answered them.

  /** Keys whose primary is NAMES[0] under the two-node list and still is
   * once ADDED takes the replica's place, so the retry pass asks the same
   * primary (a key that moved to ADDED would be stored there legitimately). */
  function keysWithPrimaryZeroAfterSwap(count: number): string[] {
    const after = new HashRing([NAMES[0], ADDED]);
    const keys = keysWithPrimaryZero(count * 4).filter((key) => after.owners(Buffer.from(key), 2)[0] === NAMES[0]);
    assert.ok(keys.length >= count, "test setup: not enough keys");
    return keys.slice(0, count);
  }

  /** Records the keys every batched follow-up of `client` is asked to send. */
  function recordFollowUps(
    client: NanocachedClient,
    method: "sendSetKeysToAddedOwners" | "sendTouchKeysToAddedOwners",
  ): number[] {
    const followed: number[] = [];
    const internals = client as unknown as Record<
      string,
      (call: unknown, slot: unknown, namespace: Uint8Array, refused: Iterable<number>, ...rest: unknown[]) => Promise<void>
    >;
    const send = internals[method].bind(client);
    internals[method] = (call, slot, namespace, refused, ...rest) => {
      const indices = [...refused];
      followed.push(...indices);
      return send(call, slot, namespace, indices, ...rest);
    };
    return followed;
  }

  for (const fireAndForget of [false, true]) {
    it(`a batched set${fireAndForget ? " (fire-and-forget)" : ""} follows up only the keys whose primary stored them`, async () => {
      const keys = keysWithPrimaryZeroAfterSwap(4);
      const client = await connect(fireAndForget);
      // The primary refuses keys[0] on both passes; the replica refuses
      // every key.
      primary.answerMultiWrongNodeTimes(keys[0], 2);
      replica.answerMultiWrongNodeFrames(1);
      await swapInAdded();
      const followed = recordFollowUps(client, "sendSetKeysToAddedOwners");

      await assert.rejects(within(client.setMany(Object.fromEntries(keys.map((key) => [key, "v"]))), "setMany"), WrongNodeError);
      await drainBackground(client);
      assert.ok(!followed.includes(0), "a key whose primary refused it on both passes was followed up");
      assert.deepEqual(
        [...followed].sort((a, b) => a - b),
        [1, 2, 3],
      );
    });

    it(`a batched touch${fireAndForget ? " (fire-and-forget)" : ""} whose primary answers En does not follow up`, async () => {
      const keys = keysWithPrimaryZero(3);
      const legacy = await startMockNode({ withoutMultiTouch: true });
      extra.push(legacy);
      for (const node of [legacy, replica]) for (const key of keys) node.store.set(key, Buffer.from("v"));
      discovery.setNodes([
        { name: NAMES[0], address: legacy.address },
        { name: NAMES[1], address: replica.address },
      ]);
      const client = await connect(fireAndForget);
      replica.answerMultiWrongNodeFrames(1);
      const added = await startMockNode();
      extra.push(added);
      discovery.setNodes([
        { name: NAMES[0], address: legacy.address },
        { name: ADDED, address: added.address },
      ]);
      const followed = recordFollowUps(client, "sendTouchKeysToAddedOwners");

      await assert.rejects(within(client.touchMany(keys, 30), "touchMany"), ServerTooOldError);
      await drainBackground(client);
      assert.equal(replica.multiTouchFrames().length, 1, "test setup: the replica leg did not run");
      assert.deepEqual(followed, []);
      assert.equal(added.multiTouchFrames().length, 0, "a key whose primary answered En was followed up");
    });
  }

  it("an expiring batched touch whose primary lost the reply still follows up", async () => {
    // The lost reply's keys are expired on their other owners anyway, so a
    // refused one of those legs must still reach the added owner.
    const keys = keysWithPrimaryZero(3);
    for (const node of [primary, replica]) for (const key of keys) node.store.set(key, Buffer.from("v"));
    const client = await connect();
    primary.failMultiTouchAfter(0);
    replica.answerMultiWrongNodeFrames(1);
    const added = await swapInAdded();

    await assert.rejects(within(client.touchMany(keys, 0), "touchMany"));
    const frames = added.multiTouchFrames();
    assert.equal(frames.length, 1, "the added owner was not expired");
    assert.deepEqual([...frames[0].keys].sort(), [...keys].sort());
    assert.equal(frames[0].ttl, 0);
  });

  it("an unexpected error in a follow-up is warned, not thrown", async () => {
    const [key] = keysWithPrimaryZero(1);
    const client = await connect();
    replica.answerWrongNodeOnSetOnce();
    const added = await swapInAdded();
    const internals = client as unknown as { memberConnection: (name: string) => Promise<unknown> };
    const memberConnection = internals.memberConnection.bind(client);
    internals.memberConnection = (name: string) => {
      if (name === ADDED) throw new TypeError("a bug");
      return memberConnection(name);
    };
    const warn = mock.method(console, "warn", () => {});
    try {
      await client.set(key, "v");
    } finally {
      warn.mock.restore();
    }
    assert.ok(
      warn.mock.calls.some((call) => call.arguments.some((argument) => argument instanceof TypeError)),
      "the follow-up's error was not warned",
    );
    assert.ok(primary.store.has(key));
    assert.ok(!added.store.has(key));
  });
});

describe("replication 3 (issue #2308)", () => {
  it("two refusing fire-and-forget replicas send to the added owner once", async () => {
    const names = ["n-one", "n-two", "n-three"];
    const nodes = new Map<string, MockNode>();
    for (const name of names) nodes.set(name, await startMockNode());
    const added = await startMockNode();
    const discovery = await startMockDiscovery(
      names.map((name) => ({ name, address: nodes.get(name)!.address })),
      { replication: 3 },
    );
    const client = await NanocachedClient.connect({
      addresses: [{ host: "127.0.0.1", port: discovery.port }],
      fireAndForgetReplicas: true,
    });
    try {
      await delay(250);
      const key = "shared-key";
      const owners = new HashRing(names).owners(Buffer.from(key), 3);
      for (const replica of owners.slice(1)) nodes.get(replica)!.answerWrongNodeOnSetOnce();
      discovery.setNodes([
        ...owners.slice(0, 2).map((name) => ({ name, address: nodes.get(name)!.address })),
        { name: ADDED, address: added.address },
      ]);

      await client.set(key, "v");
      await drainBackground(client);
      assert.ok(added.store.has(key));
      assert.equal(added.setCount(), 1);
      assert.equal(client.stats().replicaWriteFailures, 2);
    } finally {
      await closeBounded(client);
      await Promise.all([discovery.close(), added.close(), ...[...nodes.values()].map((node) => node.close())]);
    }
  });
});
