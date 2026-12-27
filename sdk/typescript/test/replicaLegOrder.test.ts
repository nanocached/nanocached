import { afterEach, describe, it, mock } from "node:test";
import assert from "node:assert/strict";
import { ConnectionLostError, NanocachedClient } from "../src/index.js";
import { HashRing } from "../src/hashRing.js";
import { WriteOrder } from "../src/writeOrder.js";
import { startMockDiscovery, startMockNode, type MockNode } from "./mockServers.js";

const [A, B, C] = [
  "5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6",
  "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47",
  "a9e1c3d5-2f4b-4a6c-8e0d-1b3c5d7e9f20",
];

interface Internals {
  maybeRefreshNodeList(options: { force: boolean }): Promise<void>;
  ownerNames(key: string, namespace: Uint8Array): string[];
  backgroundReplicaWrites: Set<Promise<void>>;
  writeOrder: WriteOrder;
  memberConnection(name: string): Promise<{
    delete(key: string): Promise<boolean>;
    getAndTouch(...args: unknown[]): Promise<Buffer | null>;
  }>;
}

type Write = (client: NanocachedClient, key: string) => Promise<unknown>;

const cleanups: Array<() => Promise<void>> = [];

afterEach(async () => {
  for (let cleanup = cleanups.pop(); cleanup !== undefined; cleanup = cleanups.pop()) await cleanup();
});

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function waitFor(condition: () => boolean, what: string): Promise<void> {
  for (let i = 0; i < 5000; i++) {
    if (condition()) return;
    await delay(1);
  }
  throw new Error(`timed out waiting for ${what}`);
}

function keysOwnedFirstBy(name: string, rings: string[][], count: number): string[] {
  const hashRings = rings.map((names) => new HashRing(names));
  const keys: string[] = [];
  for (let i = 0; keys.length < count; i++) {
    const owners = hashRings.map((ring) => ring.owners(Buffer.from(`k${i}`), 2)[0]);
    if (owners[0] === name && owners.slice(1).every((owner) => owner === B)) keys.push(`k${i}`);
  }
  return keys;
}

async function startScene() {
  const nodes = new Map<string, MockNode>();
  for (const name of [A, B, C]) {
    const node = await startMockNode();
    cleanups.push(() => node.close());
    nodes.set(name, node);
  }
  const roster = (names: string[]) => names.map((name) => ({ name, address: nodes.get(name)!.address }));
  const discovery = await startMockDiscovery(roster([A, B]), { replication: 2 });
  cleanups.push(() => discovery.close());
  const client = await NanocachedClient.connect({
    addresses: [{ host: "127.0.0.1", port: discovery.port }],
    fireAndForgetReplicas: true,
  });
  cleanups.push(() => client.close());
  const internals = client as unknown as Internals;
  const primary = nodes.get(A)!;
  const replica = nodes.get(B)!;
  return {
    client,
    internals,
    primary,
    replica,
    holdALeg: async (write: () => Promise<unknown>): Promise<void> => {
      const retries = client.stats().transientRetries;
      replica.answerRetryableTimes(1);
      await write();
      await waitFor(() => client.stats().transientRetries === retries + 1, "the replica to put the leg off");
    },
    drained: async (): Promise<void> => {
      await waitFor(() => internals.backgroundReplicaWrites.size === 0, "the detached legs to end");
    },
    replacePrimary: async (): Promise<void> => {
      discovery.setNodes(roster([B, C]));
      await internals.maybeRefreshNodeList({ force: true });
    },
  };
}

const set =
  (value: string): Write =>
  (c, k) =>
    c.set(k, value);
const remove: Write = (c, k) => c.delete(k);
const removeIfMatches: Write = async (c, k) => {
  const read = await c.getWithToken(k);
  assert.equal(await c.deleteIfMatches(k, read!.token), true);
};

describe("a background replica leg that lands late (issue #2600)", () => {
  const rounds: Array<{ name: string; stored?: string; earlier: Write; later: Write; want?: string }> = [
    { name: "set, set", earlier: set("old"), later: set("new"), want: "new" },
    { name: "set, delete", earlier: set("old"), later: remove },
    { name: "set, expiring touch", earlier: set("old"), later: (c, k) => c.touch(k, 0) },
    { name: "set, expiring get", earlier: set("old"), later: (c, k) => c.getAndTouch(k, 0) },
    { name: "set, clear", earlier: set("old"), later: (c) => c.namespace("").clear() },
    { name: "set, clear all", earlier: set("old"), later: (c) => c.clearAll() },
    { name: "set, incr", earlier: set("1"), later: (c, k) => c.incr(k), want: "2" },
    { name: "set, conditional set", earlier: set("old"), later: (c, k) => c.replaceIfPresent(k, "new"), want: "new" },
    { name: "set, conditional delete", earlier: set("old"), later: removeIfMatches },
    { name: "set, batched set", earlier: set("old"), later: (c, k) => c.setMany({ [k]: "new" }), want: "new" },
    { name: "set, batched expiring touch", earlier: set("old"), later: (c, k) => c.touchMany([k], 0) },
    { name: "set, batched expiring get", earlier: set("old"), later: (c, k) => c.getManyAndTouch([k], 0) },
    { name: "delete, set", stored: "old", earlier: remove, later: set("new"), want: "new" },
    { name: "expiring touch, set", stored: "old", earlier: (c, k) => c.touch(k, 0), later: set("new"), want: "new" },
    { name: "incr, set", stored: "1", earlier: (c, k) => c.incr(k), later: set("new"), want: "new" },
    { name: "conditional set, set", earlier: (c, k) => c.putIfAbsent(k, "old"), later: set("new"), want: "new" },
    { name: "conditional delete, set", stored: "old", earlier: removeIfMatches, later: set("new"), want: "new" },
    { name: "batched set, set", earlier: (c, k) => c.setMany({ [k]: "old" }), later: set("new"), want: "new" },
    {
      name: "batched expiring touch, set",
      stored: "old",
      earlier: (c, k) => c.touchMany([k], 0),
      later: set("new"),
      want: "new",
    },
    { name: "set, set of another key", earlier: set("old"), later: (c, k) => c.set(`${k}-other`, "new"), want: "old" },
    { name: "set, touch that keeps the key", earlier: set("old"), later: (c, k) => c.touch(k, 300), want: "old" },
    { name: "set, clear of another namespace", earlier: set("old"), later: (c) => c.namespace("ns").clear(), want: "old" },
  ];

  for (const { name, stored, earlier, later, want } of rounds) {
    it(`leaves both owners with the later write: ${name}`, { timeout: 10_000 }, async () => {
      const { client, internals, primary, replica, holdALeg, drained } = await startScene();
      const [key] = keysOwnedFirstBy(A, [[A, B]], 1);
      if (stored !== undefined) for (const node of [primary, replica]) node.store.set(key, Buffer.from(stored));
      await holdALeg(() => earlier(client, key));
      await later(client, key);
      await drained();
      assert.deepEqual(
        [primary, replica].map((node) => node.store.get(key)?.toString()),
        [want, want],
      );
      assert.equal(client.stats().replicaWriteFailures, 0);
      assert.equal(internals.writeOrder.size, 0);
    });
  }

  it("leaves out only the key of a batch written since", { timeout: 10_000 }, async () => {
    const { client, replica, holdALeg, drained } = await startScene();
    const [rewritten, untouched] = keysOwnedFirstBy(A, [[A, B]], 2);
    await holdALeg(() => client.setMany({ [rewritten]: "old", [untouched]: "kept" }));
    await client.set(rewritten, "new");
    await drained();
    assert.equal(replica.store.get(rewritten)?.toString(), "new");
    assert.equal(replica.store.get(untouched)?.toString(), "kept");
    assert.equal(client.stats().replicaWriteFailures, 0);
  });

  const batches: Array<{
    name: string;
    batch: (client: NanocachedClient, keys: string[]) => Promise<unknown>;
    want?: string;
    ttl?: number;
  }> = [
    { name: "touchMany", batch: (c, keys) => c.touchMany(keys, 0) },
    { name: "getManyAndTouch", batch: (c, keys) => c.getManyAndTouch(keys, 300), want: "old", ttl: 300 },
  ];
  for (const { name, batch, want, ttl } of batches) {
    it(`leaves out only the key written since from a second frame: ${name}`, { timeout: 10_000 }, async () => {
      const { client, primary, replica, holdALeg, drained } = await startScene();
      const keys = keysOwnedFirstBy(A, [[A, B]], 402);
      const [untouched, rewritten] = keys.slice(-2);
      for (const node of [primary, replica]) for (const key of keys) node.store.set(key, Buffer.from("old"));
      await holdALeg(() => batch(client, keys));
      await client.set(rewritten, "new", 10);
      await drained();
      for (const node of [primary, replica]) {
        assert.equal(node.store.get(rewritten)?.toString(), "new");
        assert.equal(node.ttlOf(rewritten), 10);
        assert.equal(node.store.get(untouched)?.toString(), want);
        assert.equal(node.ttlOf(untouched), ttl);
      }
      assert.equal(client.stats().replicaWriteFailures, 0);
    });
  }

  const promotions: Array<{ name: string; later: Write; want?: string }> = [
    { name: "set", later: set("7"), want: "7" },
    { name: "incr", later: (c, k) => c.incr(k), want: "2" },
    { name: "conditional set", later: (c, k) => c.replaceIfPresent(k, "7"), want: "7" },
    { name: "conditional delete", later: removeIfMatches },
    { name: "expiring get", later: (c, k) => c.getAndTouch(k, 0) },
    { name: "batched expiring get", later: (c, k) => c.getManyAndTouch([k], 0) },
  ];
  for (const { name, later, want } of promotions) {
    it(`does not undo a write to the node that became the primary: ${name}`, { timeout: 10_000 }, async () => {
      const { client, internals, primary, replica, holdALeg, drained, replacePrimary } = await startScene();
      const rings = [
        [A, B],
        [B, C],
      ];
      const [key] = keysOwnedFirstBy(A, rings, 1);
      for (const node of [primary, replica]) node.store.set(key, Buffer.from("1"));
      await holdALeg(() => client.set(key, "1"));
      await replacePrimary();
      assert.equal(internals.ownerNames(key, new Uint8Array())[0], B);
      await later(client, key);
      await drained();
      assert.equal(replica.store.get(key)?.toString(), want);
    });
  }

  async function startPromotedScene() {
    const scene = await startScene();
    const rings = [
      [A, B],
      [B, C],
    ];
    const [key] = keysOwnedFirstBy(A, rings, 1);
    for (const node of [scene.primary, scene.replica]) node.store.set(key, Buffer.from("1"));
    return { ...scene, key };
  }

  it("is overtaken by an expiring get that has not been answered", { timeout: 10_000 }, async () => {
    const { client, internals, replica, key, holdALeg, drained, replacePrimary } = await startPromotedScene();
    await holdALeg(() => client.set(key, "1"));
    await replacePrimary();
    const connection = await internals.memberConnection(B);
    const getAndTouch = connection.getAndTouch.bind(connection);
    mock.method(connection, "getAndTouch", async (...args: unknown[]) => {
      const value = await getAndTouch(...args);
      await delay(200);
      return value;
    });
    await client.getAndTouch(key, 0);
    await drained();
    assert.equal(replica.store.has(key), false);
  });

  it("is still sent after a later set with an invalid TTL", { timeout: 10_000 }, async () => {
    const { client, replica, key, holdALeg, drained } = await startPromotedScene();
    await holdALeg(() => client.set(key, "old"));
    await assert.rejects(client.set(key, "new", -1), RangeError);
    await drained();
    assert.equal(replica.store.get(key)?.toString(), "old");
  });

  it("is still sent to the new primary when the old one lost the reply to a later write", { timeout: 10_000 }, async () => {
    const { client, internals, replica, key, holdALeg, drained, replacePrimary } = await startPromotedScene();
    await holdALeg(() => client.set(key, "old"));
    const memberConnection = internals.memberConnection.bind(client);
    mock.method(await memberConnection(A), "delete", async () => {
      await replacePrimary();
      throw new ConnectionLostError("lost");
    });
    mock.method(internals, "memberConnection", async (name: string) => {
      if (name === B) throw new ConnectionLostError("unreachable", { requestWasSent: false });
      return memberConnection(name);
    });
    await assert.rejects(client.delete(key), ConnectionLostError);
    await drained();
    assert.equal(replica.deleteCount(), 0);
    assert.equal(replica.store.get(key)?.toString(), "old");
  });

  it("is overtaken by a follow-up to its node", () => {
    const order = new WriteOrder();
    const namespace = new Uint8Array();
    const keys = [Buffer.from("k")];
    const earlier = order.begin(namespace, keys, true);
    earlier.settle(true);
    const later = order.begin(namespace, keys, true);
    later.settle(true);
    assert.equal(order.admits(later, "a", namespace, keys)(), true);
    assert.equal(earlier.legTo("a")!(), false);
    assert.equal(earlier.legTo("b")!(), true);
  });
});
