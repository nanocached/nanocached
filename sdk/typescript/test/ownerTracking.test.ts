import { afterEach, describe, it } from "node:test";
import assert from "node:assert/strict";
import { ConnectionLostError, NanocachedClient, WrongNodeError, type NanocachedClientOptions } from "../src/index.js";
import { FIRE_AND_FORGET_TUNING } from "../src/client.js";
import { HashRing } from "../src/hashRing.js";
import { REQUEST_TIMEOUT_TUNING, type Connection } from "../src/connection.js";
import type { Admission, WriteCall, WriteOrder } from "../src/writeOrder.js";
import { startMockDiscovery, startMockNode, type MockDiscovery, type MockNode } from "./mockServers.js";

const NAMES = ["5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6", "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47"];
const ADDED = "a9e1c3d5-2f4b-4a6c-8e0d-1b3c5d7e9f20";

interface Internals {
  maybeRefreshNodeList(options: { force: boolean }): Promise<void>;
  ownerNames(key: string, namespace: Uint8Array): string[];
  backgroundReplicaWrites: Set<Promise<void>>;
  waitingFollowUps: Set<Promise<void>>;
  writeOrder: WriteOrder;
  memberConnection(name: string): Promise<unknown>;
  trackReplicaWrite(call: WriteCall, start: (slot: object) => Promise<void>): Promise<void>;
  sendToAddedOwners(
    call: WriteCall,
    slot: object | undefined,
    key: string,
    namespace: Uint8Array,
    sent: Set<string>,
    send: (connection: Connection, admit?: Admission) => Promise<unknown>,
  ): Promise<void>;
}

function internals(client: NanocachedClient): Internals {
  return client as unknown as Internals;
}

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

const cleanups: Array<() => Promise<void>> = [];

afterEach(async () => {
  for (let cleanup = cleanups.pop(); cleanup !== undefined; cleanup = cleanups.pop()) await within(cleanup(), "a cleanup");
});

async function startNode(): Promise<MockNode> {
  const node = await startMockNode();
  cleanups.push(() => node.close().catch(() => {}));
  return node;
}

async function startCluster(
  names: readonly string[],
  options: Partial<NanocachedClientOptions> = {},
): Promise<{ nodes: MockNode[]; discovery: MockDiscovery; client: NanocachedClient }> {
  const nodes = await Promise.all(names.map(() => startNode()));
  const discovery = await startMockDiscovery(
    names.map((name, i) => ({ name, address: nodes[i].address })),
    { replication: 2 },
  );
  cleanups.push(() => discovery.close());
  const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }], ...options });
  cleanups.push(() => client.close());
  await delay(250);
  return { nodes, discovery, client };
}

function keysMovingToAdded(count: number): string[] {
  const before = new HashRing(NAMES);
  const after = new HashRing([NAMES[0], ADDED]);
  const keys: string[] = [];
  for (let i = 0; keys.length < count; i++) {
    const key = Buffer.from(`k${i}`);
    if (before.owners(key, 2)[0] === NAMES[0] && after.owners(key, 2)[0] === ADDED) keys.push(`k${i}`);
  }
  return keys;
}

describe("a detached follow-up and the writes that came after it (issue #2516)", () => {
  interface Scene {
    client: NanocachedClient;
    primary: MockNode;
    added: MockNode;
    key: string;
    untouched: string;
    refuseWhileARefreshRuns(write: () => Promise<unknown>): Promise<void>;
  }

  async function startScene(stored?: string): Promise<Scene> {
    const { nodes, discovery, client } = await startCluster(NAMES, { fireAndForgetReplicas: true });
    const [primary, refusing] = nodes;
    const added = await startNode();
    const [key, untouched, opener] = keysMovingToAdded(3);
    if (stored !== undefined) for (const node of [primary, refusing, added]) node.store.set(key, Buffer.from(stored));
    discovery.setNodes([
      { name: NAMES[0], address: primary.address },
      { name: ADDED, address: added.address },
    ]);
    return {
      client,
      primary,
      added,
      key,
      untouched,
      refuseWhileARefreshRuns: async (write) => {
        discovery.delayLists(200);
        const fetches = discovery.listCount();
        refusing.answerWrongNodeOnSetOnce();
        await client.set(opener, "opens the refresh");
        await waitFor(() => discovery.listCount() === fetches + 1, "the first refresh to start");
        refusing.answerMultiWrongNodeFrames(100);
        for (let i = 0; i < 2; i++) refusing.answerWrongNodeOnce();
        await write();
        await waitFor(
          () => internals(client).ownerNames(key, new Uint8Array())[0] === ADDED,
          "the first refresh to install the new list",
        );
      },
    };
  }

  const rounds: Array<{
    name: string;
    stored?: string;
    earlier: (client: NanocachedClient, key: string) => Promise<unknown>;
    later: (client: NanocachedClient, key: string) => Promise<unknown>;
    want: string | undefined;
    clears?: boolean;
  }> = [
    { name: "set then set", earlier: (c, k) => c.set(k, "old"), later: (c, k) => c.set(k, "new"), want: "new" },
    { name: "set then delete", earlier: (c, k) => c.set(k, "old"), later: (c, k) => c.delete(k), want: undefined },
    { name: "set then expiring touch", earlier: (c, k) => c.set(k, "old"), later: (c, k) => c.touch(k, 0), want: undefined },
    {
      name: "set then clear",
      earlier: (c, k) => c.set(k, "old"),
      later: (c) => c.namespace("").clear(),
      want: undefined,
      clears: true,
    },
    { name: "set then clear all", earlier: (c, k) => c.set(k, "old"), later: (c) => c.clearAll(), want: undefined, clears: true },
    { name: "delete then set", stored: "old", earlier: (c, k) => c.delete(k), later: (c, k) => c.set(k, "new"), want: "new" },
    {
      name: "expiring touch then set",
      stored: "old",
      earlier: (c, k) => c.touch(k, 0),
      later: (c, k) => c.set(k, "new"),
      want: "new",
    },
    {
      name: "expiring get-and-touch then set",
      stored: "old",
      earlier: (c, k) => c.getAndTouch(k, 0),
      later: (c, k) => c.set(k, "new"),
      want: "new",
    },
    { name: "increment then increment", stored: "5", earlier: (c, k) => c.incr(k), later: (c, k) => c.incr(k, 5), want: "10" },
    {
      name: "conditional set then conditional delete",
      earlier: (c, k) => c.putIfAbsent(k, "old"),
      later: async (c, k) => {
        await c.set(k, "new");
        const read = await c.getWithToken(k);
        assert.equal(await c.deleteIfMatches(k, read!.token), true);
      },
      want: undefined,
    },
    { name: "batched set then set", earlier: (c, k) => c.setMany({ [k]: "old" }), later: (c, k) => c.set(k, "new"), want: "new" },
    { name: "set then batched set", earlier: (c, k) => c.set(k, "old"), later: (c, k) => c.setMany({ [k]: "new" }), want: "new" },
    {
      name: "batched expiring touch then set",
      stored: "old",
      earlier: (c, k) => c.touchMany([k], 0),
      later: (c, k) => c.set(k, "new"),
      want: "new",
    },
  ];

  for (const round of rounds) {
    it(`leaves out a key a later call has written: ${round.name}`, async () => {
      const scene = await startScene(round.stored);
      const { client, added, key, untouched } = scene;
      await scene.refuseWhileARefreshRuns(async () => {
        await round.earlier(client, key);
        await client.setMany({ [untouched]: "kept" });
      });
      await round.later(client, key);
      if (!round.clears) await waitFor(() => added.store.has(untouched), "the follow-up of the key written once");
      await waitFor(() => internals(client).backgroundReplicaWrites.size === 0, "the detached legs to end");
      assert.equal(added.store.get(key)?.toString(), round.want);
      assert.equal(internals(client).writeOrder.size, 0);
    });
  }

  it("leaves out only the keys of a batch written since", async () => {
    const scene = await startScene();
    const { client, added, key, untouched } = scene;
    await scene.refuseWhileARefreshRuns(() => client.setMany({ [key]: "old", [untouched]: "kept" }));
    await client.set(key, "new");
    await waitFor(() => added.store.has(untouched), "the follow-up of the key written once");
    await waitFor(() => internals(client).backgroundReplicaWrites.size === 0, "the detached legs to end");
    assert.equal(added.store.get(key)?.toString(), "new");
  });

  it("still sends a key a later touch only kept", async () => {
    const scene = await startScene();
    await scene.refuseWhileARefreshRuns(() => scene.client.set(scene.key, "v"));
    await scene.client.touch(scene.key, 60);
    await waitFor(() => scene.added.store.has(scene.key), "the follow-up");
  });

  const wroteNothing: Array<{
    name: string;
    earlier: (client: NanocachedClient, key: string) => Promise<unknown>;
    later: (client: NanocachedClient, key: string) => Promise<unknown>;
    answer: unknown;
    want: string | undefined;
  }> = [
    {
      name: "increment of a missing key",
      earlier: (c, k) => c.delete(k),
      later: (c, k) => c.incr(k),
      answer: null,
      want: undefined,
    },
    {
      name: "put if absent of a present key",
      earlier: (c, k) => c.set(k, "new"),
      later: (c, k) => c.putIfAbsent(k, "other"),
      answer: false,
      want: "new",
    },
    {
      name: "conditional delete that does not match",
      earlier: (c, k) => c.set(k, "new"),
      later: (c, k) => c.deleteIfMatches(k, "0".repeat(32)),
      answer: false,
      want: "new",
    },
  ];

  for (const round of wroteNothing) {
    it(`a later call that wrote nothing does not stop the follow-up: ${round.name}`, async () => {
      const scene = await startScene("old");
      await scene.refuseWhileARefreshRuns(async () => {
        await round.earlier(scene.client, scene.key);
        assert.equal(await round.later(scene.client, scene.key), round.answer);
      });
      await waitFor(
        () => scene.added.store.get(scene.key)?.toString() === round.want,
        "the earlier write to reach the added owner",
      );
    });
  }

  async function startSlowFollowUp(): Promise<{ client: NanocachedClient; primary: MockNode; added: MockNode; keys: string[] }> {
    const { nodes, discovery, client } = await startCluster(NAMES, { fireAndForgetReplicas: true });
    const added = await startNode();
    added.delaySets(1500);
    const before = new HashRing(NAMES);
    const after = new HashRing([NAMES[0], ADDED]);
    const keys = Array.from({ length: 200 }, (_, i) => `k${i}`).filter((key) =>
      [before, after].every((ring) => ring.owners(Buffer.from(key), 2)[0] === NAMES[0]),
    );
    discovery.setNodes([
      { name: NAMES[0], address: nodes[0].address },
      { name: ADDED, address: added.address },
    ]);
    nodes[1].answerWrongNodeOnSetOnce();
    await client.set(keys[0], "old");
    await waitFor(() => added.setCount() === 1, "the follow-up to be sent");
    return { client, primary: nodes[0], added, keys };
  }

  it("a write does not wait for a follow-up of its key that is being sent", async () => {
    const { client, added, keys } = await startSlowFollowUp();
    const started = performance.now();
    await within(client.set(keys[0], "new"), "the later set");
    const elapsed = performance.now() - started;
    assert.ok(elapsed < 700, `the write took ${elapsed} ms`);
    await waitFor(() => added.setCount() === 2 && added.store.get(keys[0])?.toString() === "new", "the newer write");
  });

  it("calls issued without awaiting keep their order while a follow-up of another key is being sent", async () => {
    const { client, primary, keys } = await startSlowFollowUp();
    const first = client.setMany({ [keys[0]]: "v", [keys[1]]: "old" });
    const second = client.set(keys[1], "new");
    await within(Promise.all([first, second]), "the two calls");
    assert.equal(primary.store.get(keys[1])?.toString(), "new");
  });
});

describe("a follow-up and a later call that has not been answered (issue #2516)", () => {
  const DEFAULT = new Uint8Array();

  async function heldFollowUp(): Promise<{
    client: NanocachedClient;
    earlier: WriteCall;
    later: WriteCall;
    added: MockNode;
    key: string;
    followUp: (slot?: object) => Promise<void>;
  }> {
    const { nodes, discovery, client } = await startCluster(NAMES, { fireAndForgetReplicas: true });
    const added = await startNode();
    const [key] = keysMovingToAdded(1);
    discovery.setNodes([
      { name: NAMES[0], address: nodes[0].address },
      { name: ADDED, address: added.address },
    ]);
    const { writeOrder } = internals(client);
    const earlier = writeOrder.begin(DEFAULT, [Buffer.from(key)], true);
    earlier.settle(true);
    const later = writeOrder.begin(DEFAULT, [Buffer.from(key)], true);
    const followUp = (slot?: object): Promise<void> =>
      internals(client).sendToAddedOwners(earlier, slot, key, DEFAULT, new Set(NAMES), (connection, admit) =>
        connection.set(key, "v", 0, DEFAULT, admit),
      );
    return { client, earlier, later, added, key, followUp };
  }

  it("waits outside the background slots", async () => {
    const { client, earlier, later, added, key, followUp } = await heldFollowUp();
    const { backgroundReplicaWrites, waitingFollowUps } = internals(client);
    const leg = internals(client).trackReplicaWrite(earlier, followUp);
    assert.equal(backgroundReplicaWrites.size, 1);
    await waitFor(() => waitingFollowUps.size === 1 && backgroundReplicaWrites.size === 0, "the follow-up to wait");
    later.settle(false);
    await within(leg, "the follow-up");
    assert.equal(added.store.get(key)?.toString(), "v");
    await waitFor(() => waitingFollowUps.size + backgroundReplicaWrites.size === 0, "the slots to be released");
  });

  it("is dropped and counted when no waiting slot is free", async () => {
    const { client, earlier, added, key, followUp } = await heldFollowUp();
    const { backgroundReplicaWrites, waitingFollowUps } = internals(client);
    const others = Array.from({ length: FIRE_AND_FORGET_TUNING.maxWaitingFollowUps }, () => Promise.resolve());
    for (const other of others) waitingFollowUps.add(other);
    try {
      await within(internals(client).trackReplicaWrite(earlier, followUp), "the follow-up");
      await waitFor(() => backgroundReplicaWrites.size === 0, "the slot to be released");
      assert.equal(waitingFollowUps.size, others.length);
    } finally {
      for (const other of others) waitingFollowUps.delete(other);
    }
    assert.equal(added.store.has(key), false);
    assert.equal(client.stats().replicaWriteFailures, 1);
  });

  it("is waited for by close(), which cuts its wait short", async () => {
    const { client, earlier, added, key, followUp } = await heldFollowUp();
    let ended = false;
    void internals(client)
      .trackReplicaWrite(earlier, followUp)
      .then(() => {
        ended = true;
      });
    await waitFor(() => internals(client).waitingFollowUps.size === 1, "the follow-up to wait");
    await within(client.close(), "close");
    assert.equal(ended, true);
    assert.equal(added.store.has(key), false);
  });

  it("does not wait when a call awaits it", async () => {
    const { client, added, key, followUp } = await heldFollowUp();
    const started = performance.now();
    await within(followUp(), "the follow-up");
    assert.ok(performance.now() - started < 2000);
    assert.equal(added.store.has(key), false);
    assert.equal(client.stats().replicaWriteFailures, 1);
  });

  for (const [name, write] of [
    ["setMany", (c: NanocachedClient, k: string): Promise<unknown> => c.setMany({ [k]: "v" })],
    ["delete", (c: NanocachedClient, k: string): Promise<unknown> => c.delete(k)],
  ] as const) {
    for (const requestWasSent of [true, false]) {
      it(`a ${name} whose resend is refused ${requestWasSent ? "may have written" : "wrote nothing"} when its first attempt was ${requestWasSent ? "sent" : "never sent"}`, async () => {
        const { client } = await startCluster(NAMES, { fireAndForgetReplicas: true });
        const [key] = keysMovingToAdded(1);
        const { writeOrder } = internals(client);
        const earlier = writeOrder.begin(DEFAULT, [Buffer.from(key)], true);
        earlier.settle(true);
        let primaryAttempts = 0;
        internals(client).memberConnection = async (member) => {
          const attempt = (): void => {
            if (member === NAMES[0] && ++primaryAttempts === 1) throw new ConnectionLostError("lost", { requestWasSent });
          };
          return {
            multiSet: async () => {
              attempt();
              return [{ kind: "wrongNode" }];
            },
            delete: async () => {
              attempt();
              throw new WrongNodeError();
            },
          };
        };
        await assert.rejects(within(write(client, key), name), WrongNodeError);
        assert.equal(primaryAttempts, 2);
        const { ready, blocked } = writeOrder.sortFollowUp(earlier, DEFAULT, [Buffer.from(key)], [0]);
        assert.deepEqual([ready.length, blocked.length], [requestWasSent ? 0 : 1, 0]);
      });
    }
  }
});

describe("owners are tracked by name across a refresh (issue #2516)", () => {
  const THREE = ["n-one", "n-two", "n-three"];
  const KEY = "k";
  const RANKED = new HashRing(THREE).owners(Buffer.from(KEY), 3);

  async function startThree(options: Partial<NanocachedClientOptions> = {}): Promise<{
    client: NanocachedClient;
    ranked: MockNode[];
    listOnly: (...ranks: number[]) => Promise<void>;
  }> {
    const { nodes, discovery, client } = await startCluster(RANKED, options);
    return {
      client,
      ranked: nodes,
      listOnly: async (...ranks) => {
        discovery.setNodes(ranks.map((rank) => ({ name: RANKED[rank], address: nodes[rank].address })));
        await delay(250);
        await internals(client).maybeRefreshNodeList({ force: true });
      },
    };
  }

  it("getMany asks the promoted owner when a refresh drops the primary mid-call", async () => {
    const { client, ranked, listOnly } = await startThree();
    ranked[1].store.set(KEY, Buffer.from("v"));
    ranked[0].goSilentAfterHandshake();
    const read = client.getMany([KEY]);
    read.catch(() => {});
    await waitFor(() => ranked[0].silentHeld() >= 1, "the read to reach the old primary");
    await listOnly(1, 2);
    assert.deepEqual([...(await within(read, "getMany"))], [[KEY, "v"]]);
  });

  it("getMany asks the replica when the primary fails but stays listed", async () => {
    const { client, ranked } = await startThree();
    ranked[1].store.set(KEY, Buffer.from("v"));
    await ranked[0].close();
    assert.deepEqual([...(await within(client.getMany([KEY]), "getMany"))], [[KEY, "v"]]);
    assert.equal(ranked[2].multiGetCount(), 0);
  });

  for (const [name, call] of [
    ["touch", (c: NanocachedClient): Promise<unknown> => c.touch(KEY, 0)],
    ["getAndTouch", (c: NanocachedClient): Promise<unknown> => c.getAndTouch(KEY, 0)],
  ] as const) {
    it(`an expiring ${name} reaches the promoted owner when a refresh drops the primary mid-call`, async () => {
      const defaultTimeoutMs = REQUEST_TIMEOUT_TUNING.timeoutMs;
      REQUEST_TIMEOUT_TUNING.timeoutMs = 1000;
      cleanups.push(async () => {
        REQUEST_TIMEOUT_TUNING.timeoutMs = defaultTimeoutMs;
      });
      const { client, ranked, listOnly } = await startThree();
      for (const node of ranked) node.store.set(KEY, Buffer.from("v"));
      ranked[0].goSilentAfterHandshake();
      const touched = call(client);
      touched.catch(() => {});
      await waitFor(() => ranked[0].silentHeld() >= 1, "the call to reach the old primary");
      await listOnly(1, 2);
      await assert.rejects(
        within(touched, name),
        (error: unknown) => error instanceof ConnectionLostError && error.requestTimedOut,
      );
      assert.deepEqual([ranked[1].store.has(KEY), ranked[2].store.has(KEY)], [false, false]);
    });
  }

  it("a delete reaches the last owner when refreshes drop both primaries it was sent to", async () => {
    const { client, ranked, listOnly } = await startThree();
    for (const node of ranked) node.store.set(KEY, Buffer.from("v"));
    ranked[0].goSilentAfterHandshake();
    ranked[1].goSilentAfterHandshake();
    const deleted = client.delete(KEY);
    deleted.catch(() => {});
    await waitFor(() => ranked[0].silentHeld() >= 1, "the delete to reach the first primary");
    await listOnly(1, 2);
    await waitFor(() => ranked[1].silentHeld() >= 1, "the retry to reach the second primary");
    await listOnly(2);
    await assert.rejects(within(deleted, "delete"), ConnectionLostError);
    assert.equal(ranked[2].store.has(KEY), false);
  });

  it("read repair probes a new primary that joined while the old one answered a miss", async () => {
    const { nodes, discovery, client } = await startCluster(NAMES, { readRepair: true });
    const added = await startNode();
    const [key] = keysMovingToAdded(1);
    added.store.set(key, Buffer.from("v"));
    nodes[0].delayGets(300);
    discovery.setNodes([
      { name: NAMES[0], address: nodes[0].address },
      { name: ADDED, address: added.address },
    ]);
    const read = client.get(key);
    await delay(50);
    await internals(client).maybeRefreshNodeList({ force: true });
    assert.equal(await within(read, "get"), "v");
    await waitFor(() => internals(client).backgroundReplicaWrites.size === 0, "the background writes to end");
    assert.equal(nodes[0].store.has(key), false);
    assert.equal(added.setCount(), 0);
    assert.equal(added.casCount(), 0);
  });
});
