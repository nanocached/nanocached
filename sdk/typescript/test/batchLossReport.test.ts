import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { createServer, type AddressInfo } from "node:net";
import { deflateRawSync } from "node:zlib";
import {
  AlreadyClosedError,
  AuthenticationError,
  ConnectionLostError,
  DecompressionError,
  NanocachedClient,
  PartialConnectionLostError,
  PartialServerTooOldError,
  PartialWrongNodeError,
  RetryableError,
} from "../src/index.js";
import { MAX_BATCH_KEYS } from "../src/client.js";
import {
  maxGetManyAndTouchInflatedBytes,
  maxMultiGetDecompressedBytes,
  setMaxGetManyAndTouchInflatedBytesForTest,
  setMaxMultiGetDecompressedBytesForTest,
} from "../src/compression.js";
import { HashRing } from "../src/hashRing.js";
import { startMockDiscovery, startMockNode, unreachablePort, type MockNode, type MultiTouchFailure } from "./mockServers.js";

const NAMES = ["5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6", "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47"];
const [PRIMARY] = NAMES;

async function startNodeHangingUpLate(): Promise<{ address: string; close(): Promise<void> }> {
  const server = createServer((socket) => {
    socket.on("error", () => {});
    setTimeout(() => socket.destroy(), 100);
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  return {
    address: `127.0.0.1:${(server.address() as AddressInfo).port}`,
    close: () => new Promise((resolve) => server.close(() => resolve())),
  };
}

async function waitFor(condition: () => boolean, what: string): Promise<void> {
  for (let i = 0; i < 500; i++) {
    if (condition()) return;
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  throw new Error(`timed out waiting for ${what}`);
}

function keyOwnedByPrimary(replication: number): string {
  const ring = new HashRing(NAMES);
  for (let i = 0; ; i++) {
    if (ring.owners(Buffer.from(`key-${i}`), replication)[0] === PRIMARY) return `key-${i}`;
  }
}

async function failureOf(call: Promise<unknown>): Promise<ConnectionLostError> {
  try {
    await call;
  } catch (error) {
    assert.ok(error instanceof ConnectionLostError, `want ConnectionLostError, got ${String(error)}`);
    return error;
  }
  throw new Error("the call succeeded");
}

async function withClient(
  addresses: string[],
  replication: number,
  run: (client: NanocachedClient, discovery: Awaited<ReturnType<typeof startMockDiscovery>>) => Promise<void>,
  { disableReconnectCooldown = true }: { disableReconnectCooldown?: boolean } = {},
): Promise<void> {
  const discovery = await startMockDiscovery(
    addresses.map((address, i) => ({ name: NAMES[i], address })),
    { replication },
  );
  const client = await NanocachedClient.connect({
    addresses: [{ host: "127.0.0.1", port: discovery.port }],
    disableReconnectCooldown,
  });
  try {
    await run(client, discovery);
  } finally {
    await client.close();
    await discovery.close();
  }
}

describe("what a batched write says about a primary it lost (issue #2532)", () => {
  it("setMany reports the primary's lost reply, not a replica that could not be dialed", async () => {
    const primary = await startMockNode();
    const replica = await startNodeHangingUpLate();
    try {
      await withClient([primary.address, replica.address], 2, async (client) => {
        primary.failAllMultiSets();
        const error = await failureOf(client.setMany({ [keyOwnedByPrimary(2)]: "v" }));
        assert.ok(error instanceof PartialConnectionLostError);
        assert.equal(primary.multiSetCount(), 2);
        assert.equal(error.requestWasSent, true);
      });
    } finally {
      await Promise.all([primary.close(), replica.close()]);
    }
  });

  it("setMany reports a primary it never reached as not sent, whatever a replica received", async () => {
    const replica = await startMockNode();
    try {
      await withClient([`127.0.0.1:${unreachablePort()}`, replica.address], 2, async (client) => {
        replica.failAllMultiSets();
        replica.delayMultiSets(100);
        const error = await failureOf(client.setMany({ [keyOwnedByPrimary(2)]: "v" }));
        assert.equal(replica.multiSetCount(), 2);
        assert.equal(error.requestWasSent, false);
      });
    } finally {
      await replica.close();
    }
  });

  const chunkedWrites: Array<[string, (node: MockNode) => void, (c: NanocachedClient, keys: string[]) => Promise<unknown>]> = [
    ["setMany", (n) => n.dropMultiSetOnce(), (c, keys) => c.setMany(Object.fromEntries(keys.map((key) => [key, "v"])))],
    ["touchMany with a TTL", (n) => n.failMultiTouchAfter(0), (c, keys) => c.touchMany(keys, 30)],
    ["touchMany without a TTL", (n) => n.failMultiTouchAfter(0), (c, keys) => c.touchMany(keys, null)],
  ];
  for (const [name, dropNextFrame, write] of chunkedWrites) {
    it(`${name} reports a key as not sent when only an earlier chunk of replica keys was`, async () => {
      const owner = await startMockNode();
      const ring = new HashRing(NAMES);
      const candidates = Array.from({ length: 4 * MAX_BATCH_KEYS }, (_, i) => `key-${i}`);
      const ownedBy = (name: string): string[] => candidates.filter((key) => ring.owners(Buffer.from(key), 2)[0] === name);
      const keys = [...ownedBy(PRIMARY).slice(0, MAX_BATCH_KEYS), ownedBy(NAMES[1])[0]];
      assert.equal(keys.length, MAX_BATCH_KEYS + 1);
      try {
        await withClient(
          [`127.0.0.1:${unreachablePort()}`, owner.address],
          2,
          async (client, discovery) => {
            dropNextFrame(owner);
            discovery.delayLists(300);
            const call = failureOf(write(client, keys));
            await waitFor(() => owner.openConnectionCount() === 0, "the first pass to lose its connection");
            dropNextFrame(owner);
            assert.equal((await call).requestWasSent, false);
          },
          { disableReconnectCooldown: false },
        );
      } finally {
        await owner.close();
      }
    });
  }

  const writes: Array<
    [string, (node: MockNode) => void, (node: MockNode) => number, (c: NanocachedClient, k: string) => Promise<unknown>]
  > = [
    ["setMany", (n) => n.dropMultiSetOnce(), (n) => n.multiSetCount(), (c, k) => c.setMany({ [k]: "v" })],
    ["touchMany", (n) => n.dropAfterTouchOnce(), (n) => n.multiTouchFrames().length, (c, k) => c.touchMany([k], 30)],
  ];
  for (const [name, loseReply, received, write] of writes) {
    it(`${name} reports a primary that received the first attempt as sent although the retry was refused`, async () => {
      const primary = await startMockNode();
      const other = await startMockNode();
      let primaryClosed = false;
      try {
        await withClient([primary.address, other.address], 1, async (client, discovery) => {
          loseReply(primary);
          discovery.delayLists(300);
          const call = failureOf(write(client, keyOwnedByPrimary(1)));
          await waitFor(() => received(primary) > 0, "the primary to receive the first attempt");
          await primary.close();
          primaryClosed = true;
          assert.equal((await call).requestWasSent, true);
        });
      } finally {
        if (!primaryClosed) await primary.close();
        await other.close();
      }
    });
  }
});

const KEYS = Array.from({ length: MAX_BATCH_KEYS + 1 }, (_, i) => `k${i}`);
const ANSWERED = KEYS.slice(0, MAX_BATCH_KEYS);
const ANSWERED_VALUES = new Map(ANSWERED.map((key) => [key, "v"]));

type Target = "a single node" | "a proxy" | "a cluster";

async function withServer(
  target: Target,
  run: (client: NanocachedClient, node: MockNode, discovery: Awaited<ReturnType<typeof startMockDiscovery>>) => Promise<void>,
  { compress = false }: { compress?: boolean } = {},
): Promise<void> {
  const node = await startMockNode();
  const discovery = await startMockDiscovery([{ name: PRIMARY, address: node.address }], { replication: 1 });
  discovery.setProxies([{ name: "proxy", address: node.address }]);
  try {
    const client = await NanocachedClient.connect({
      addresses: [{ host: "127.0.0.1", port: target === "a single node" ? node.port : discovery.port }],
      viaProxy: target === "a proxy",
      disableReconnectCooldown: true,
      compress,
    });
    try {
      await run(client, node, discovery);
    } finally {
      await client.close();
    }
  } finally {
    await discovery.close();
    await node.close();
  }
}

function storeAll(node: MockNode): void {
  for (const key of KEYS) node.store.set(key, Buffer.from("v"));
}

async function assertKeeps(
  call: Promise<unknown>,
  partialValues: unknown,
  cause?: typeof RetryableError | typeof AuthenticationError | typeof AlreadyClosedError,
  PartialError: typeof PartialConnectionLostError | typeof PartialServerTooOldError = PartialConnectionLostError,
): Promise<void> {
  await assert.rejects(call, (error: unknown) => {
    assert.ok(error instanceof PartialError, String(error));
    assert.deepEqual(error.partialValues, partialValues);
    if (cause) assert.ok(error.cause instanceof cause, String(error.cause));
    return true;
  });
}

describe("getManyAndTouch(keys, 0) keeps the values of the frames answered before a failing one (issue #2605)", () => {
  async function withFailingServer(
    target: Target,
    answeredFrames: number,
    failure: MultiTouchFailure,
    run: (client: NanocachedClient) => Promise<void>,
  ): Promise<void> {
    await withServer(target, async (client, node) => {
      storeAll(node);
      node.failMultiTouchAfter(answeredFrames, failure);
      await run(client);
    });
  }

  for (const target of ["a proxy", "a single node"] as const) {
    it(`${target} answering R to a later frame`, async () => {
      await withFailingServer(target, 1, "R", (client) =>
        assertKeeps(client.getManyAndTouch(KEYS, 0), ANSWERED_VALUES, RetryableError),
      );
    });

    it(`${target} answering En to a later frame`, async () => {
      await withFailingServer(target, 1, "En", (client) =>
        assertKeeps(client.getManyAndTouch(KEYS, 0), ANSWERED_VALUES, undefined, PartialServerTooOldError),
      );
    });
  }

  it("the raw-bytes form keeps them too", async () => {
    await withFailingServer("a proxy", 1, "R", (client) =>
      assertKeeps(client.getManyAndTouchBytes(KEYS, 0), new Map(ANSWERED.map((key) => [key, Buffer.from("v")])), RetryableError),
    );
  });

  it("the client closed before a later frame could be resent", async () => {
    await withFailingServer("a proxy", 1, "R", async (client) => {
      const kept = assertKeeps(client.getManyAndTouch(KEYS, 0), ANSWERED_VALUES, AlreadyClosedError);
      await waitFor(() => client.stats().transientRetries === 1, "the first R");
      await Promise.all([kept, client.close()]);
    });
  });

  it("nothing to keep: R to the first frame, or to a touchMany, stays a bare RetryableError", async () => {
    await withFailingServer("a proxy", 0, "R", async (client) => {
      await Promise.all([
        assert.rejects(client.getManyAndTouch(KEYS, 0), RetryableError),
        assert.rejects(client.touchMany(KEYS, 0), RetryableError),
      ]);
    });
  });
});

describe("a value that does not decompress is left out of a getManyAndTouch partial error, whatever the TTL (issue #2605)", () => {
  const TTL = 30;

  async function assertLeavesOut(
    client: NanocachedClient,
    keys: readonly string[],
    PartialError: typeof PartialConnectionLostError | typeof PartialServerTooOldError | typeof PartialWrongNodeError,
    kept: readonly string[],
  ): Promise<void> {
    await assert.rejects(client.getManyAndTouch(keys, TTL), (error: unknown) => {
      assert.ok(error instanceof PartialError, String(error));
      assert.deepEqual(error.partialValues, new Map(kept.map((key) => [key, "v"])));
      return true;
    });
  }

  for (const [failure, PartialError] of [
    ["R", PartialConnectionLostError],
    ["En", PartialServerTooOldError],
    ["drop", PartialConnectionLostError],
  ] as const) {
    it(`a single node failing a later frame with ${failure}`, async () => {
      const keys = Array.from({ length: MAX_BATCH_KEYS + 1 }, (_, i) => `k${i}`);
      const node = await startMockNode();
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }], compress: true });
      try {
        await client.setMany(Object.fromEntries(keys.map((key) => [key, "v"])));
        node.store.set("k0", Buffer.from("not compressed"));
        node.failMultiTouchAfter(1, failure);
        await assertLeavesOut(client, keys, PartialError, keys.slice(1, MAX_BATCH_KEYS));
      } finally {
        await client.close();
        await node.close();
      }
    });
  }

  for (const [answer, PartialError] of [
    ["En", PartialServerTooOldError],
    ["W", PartialWrongNodeError],
    ["drop", PartialConnectionLostError],
  ] as const) {
    it(`a cluster where another primary's answer is ${answer}`, async () => {
      const ring = new HashRing(NAMES);
      const ownedBy = (name: string): string[] =>
        Array.from({ length: 50 }, (_, i) => `key-${i}`).filter((key) => ring.owners(Buffer.from(key), 1)[0] === name);
      const [bad, good] = ownedBy(PRIMARY);
      const [failing] = ownedBy(NAMES[1]);
      const nodes = [await startMockNode(), await startMockNode({ withoutMultiTouch: answer === "En" })];
      const discovery = await startMockDiscovery(
        nodes.map((node, i) => ({ name: NAMES[i], address: node.address })),
        { replication: 1 },
      );
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: discovery.port }],
        compress: true,
        disableReconnectCooldown: true,
      });
      try {
        await client.setMany({ [bad]: "v", [good]: "v", [failing]: "v" });
        nodes[0].store.set(bad, Buffer.from("not compressed"));
        if (answer === "W") nodes[1].answerMultiWrongNodeTimes(failing, 2);
        if (answer === "drop") await nodes[1].close();
        await assertLeavesOut(client, [bad, good, failing], PartialError, [good]);
      } finally {
        await client.close();
        await discovery.close();
        await nodes[0].close();
        if (answer !== "drop") await nodes[1].close();
      }
    });
  }
});

describe("getMany and setMany keep the answers of the frames before a failing one (issue #2646)", () => {
  const VALUES = Object.fromEntries(KEYS.map((key) => [key, "v"]));

  it("getMany in a cluster whose node rejects the redial", async () => {
    await withServer("a cluster", async (client, node) => {
      storeAll(node);
      node.dropMultiGetOnce(1);
      node.rejectLogins();
      await assertKeeps(client.getMany(KEYS), ANSWERED_VALUES, AuthenticationError);
    });
  });

  for (const target of ["a single node", "a proxy"] as const) {
    it(`getMany against ${target} answering R to a later frame`, async () => {
      await withServer(target, async (client, node) => {
        storeAll(node);
        node.answerRetryableAfterBatchFrames(1);
        await assertKeeps(client.getMany(KEYS), ANSWERED_VALUES, RetryableError);
      });
    });

    it(`setMany against ${target} answering R to a later frame`, async () => {
      await withServer(target, async (client, node) => {
        node.answerRetryableAfterBatchFrames(1);
        await assertKeeps(client.setMany(VALUES), ANSWERED, RetryableError);
      });
    });
  }

  it("a cluster setMany does not report a frame the primary received as never sent", async () => {
    await withServer("a cluster", async (client, node, discovery) => {
      const keys = Array.from({ length: 2 * MAX_BATCH_KEYS + 1 }, (_, i) => `k${i}`);
      discovery.delayLists(300);
      node.answerRetryableAfterBatchFrames(1);
      const call = failureOf(client.setMany(Object.fromEntries(keys.map((key) => [key, "v"]))));
      await waitFor(() => client.stats().transientRetries === 3, "the first pass to give up");
      node.answerRetryableAfterBatchFrames(1);
      const error = await call;
      assert.ok(error instanceof PartialConnectionLostError);
      assert.deepEqual(error.partialValues, keys.slice(0, 2 * MAX_BATCH_KEYS));
      assert.equal(error.requestWasSent, true);
    });
  });

  it("the client closed before a later frame could be resent", async () => {
    const calls: Array<[(client: NanocachedClient) => Promise<unknown>, unknown]> = [
      [(client) => client.getMany(KEYS), ANSWERED_VALUES],
      [(client) => client.setMany(VALUES), ANSWERED],
    ];
    for (const [call, partialValues] of calls) {
      await withServer("a proxy", async (client, node) => {
        storeAll(node);
        node.answerRetryableAfterBatchFrames(1);
        const kept = assertKeeps(call(client), partialValues, AlreadyClosedError);
        await waitFor(() => client.stats().transientRetries === 1, "the first R");
        await Promise.all([kept, client.close()]);
      });
    }
  });

  it("a value that does not decompress is left out instead of replacing the error", async () => {
    await withServer(
      "a proxy",
      async (client, node) => {
        await client.setMany(VALUES);
        node.store.set("k0", Buffer.from("not compressed"));
        node.answerRetryableAfterBatchFrames(1);
        await assertKeeps(client.getMany(KEYS), new Map([...ANSWERED_VALUES].slice(1)), RetryableError);
      },
      { compress: true },
    );
  });

  for (const target of ["a single node", "a cluster"] as const) {
    it(`${target}: such a value does not replace a PartialWrongNodeError`, async () => {
      await withServer(
        target,
        async (client, node) => {
          await client.setMany({ bad: "v", good: "v", refused: "v" });
          node.store.set("bad", Buffer.from("not compressed"));
          node.answerMultiWrongNodeTimes("refused", 2);
          await assert.rejects(client.getMany(["bad", "good", "refused"]), (error: unknown) => {
            assert.ok(error instanceof PartialWrongNodeError, String(error));
            assert.deepEqual(error.partialValues, new Map([["good", "v"]]));
            return true;
          });
        },
        { compress: true },
      );
    });
  }

  it("in a cluster such a value fails the batch only when nothing else does", async () => {
    await withServer(
      "a cluster",
      async (client, node) => {
        await client.setMany(VALUES);
        node.store.set("k0", Buffer.from("not compressed"));
        await assert.rejects(client.getMany(KEYS), DecompressionError);
        node.dropMultiGetOnce(1);
        node.rejectLogins();
        await assertKeeps(client.getMany(KEYS), new Map([...ANSWERED_VALUES].slice(1)), AuthenticationError);
      },
      { compress: true },
    );
  });

  it("a cluster reports the failure also when the only hits do not decompress", async () => {
    await withServer(
      "a cluster",
      async (client, node) => {
        node.store.set("k0", Buffer.from("not compressed"));
        node.dropMultiGetOnce(1);
        node.rejectLogins();
        await assertKeeps(client.getMany(KEYS), new Map(), AuthenticationError);
      },
      { compress: true },
    );
  });

  const CUT_SHORT = Buffer.concat([Buffer.from([1]), deflateRawSync(Buffer.alloc(200_000, "v")).subarray(0, -1)]);

  async function withTouchLimits(returned: number, inflated: number, run: () => Promise<void>): Promise<void> {
    const savedReturned = maxMultiGetDecompressedBytes;
    const savedInflated = maxGetManyAndTouchInflatedBytes;
    setMaxMultiGetDecompressedBytesForTest(returned);
    setMaxGetManyAndTouchInflatedBytesForTest(inflated);
    try {
      await run();
    } finally {
      setMaxMultiGetDecompressedBytesForTest(savedReturned);
      setMaxGetManyAndTouchInflatedBytesForTest(savedInflated);
    }
  }

  async function touchedWithSizes(client: NanocachedClient, sizes: Record<string, number>): Promise<string[]> {
    await client.setMany(Object.fromEntries(Object.entries(sizes).map(([key, size]) => [key, "v".repeat(size)])));
    return [...(await client.getManyAndTouch(Object.keys(sizes), 0)).keys()];
  }

  it("getManyAndTouch(keys, 0) counts a failed decompression towards what it may inflate, not what it may return", async () => {
    await withServer(
      "a proxy",
      async (client, node) => {
        await client.setMany({ first: "v", last: "v" });
        assert.deepEqual([...(await client.getManyAndTouch(["first", "last"], 0)).keys()], ["first", "last"]);
        await client.setMany({ first: "v", last: "v" });
        node.store.set("first", CUT_SHORT);
        await withTouchLimits(100_000, 300_000, async () => {
          assert.deepEqual(await client.getManyAndTouch(["first", "last"], 0), new Map([["last", "v"]]));
        });
        await client.setMany({ last: "v" });
        node.store.set("first", CUT_SHORT);
        await withTouchLimits(100_000, 100_000, async () => {
          assert.deepEqual(await client.getManyAndTouch(["first", "last"], 0), new Map());
        });
      },
      { compress: true },
    );
  });

  for (const target of ["a proxy", "a cluster"] as const) {
    it(`${target}: getManyAndTouch(keys, 0) returns the values that fit after one that does not`, async () => {
      await withServer(
        target,
        async (client, node) => {
          await withTouchLimits(1000, 100_000, async () => {
            assert.deepEqual(await touchedWithSizes(client, { a: 600, b: 600, c: 300, d: 200, e: 100, f: 0 }), [
              "a",
              "c",
              "e",
              "f",
            ]);
            assert.equal(node.store.size, 0);
          });
        },
        { compress: true },
      );
    });

    it(`${target}: getManyAndTouch(keys, 0) inflates nothing more once it has inflated its limit`, async () => {
      await withServer(
        target,
        async (client) => {
          await withTouchLimits(1000, 1500, async () => {
            assert.deepEqual(await touchedWithSizes(client, { a: 600, b: 600, c: 300, d: 1, e: 0 }), ["a", "c"]);
            assert.deepEqual(await touchedWithSizes(client, { a: 600, b: 600, c: 600, d: 1 }), ["a"]);
            assert.deepEqual(await touchedWithSizes(client, { a: 600, b: 600, c: 299, d: 1 }), ["a", "c", "d"]);
          });
        },
        { compress: true },
      );
    });
  }

  it("values rejected before they inflate do not spend the decompression budget", async () => {
    await withServer(
      "a proxy",
      async (client, node) => {
        await client.setMany(VALUES);
        const neverCompressed = Buffer.concat([Buffer.from([1]), Buffer.alloc(10_000, 0xff)]);
        for (const key of KEYS.slice(1)) node.store.set(key, neverCompressed);
        node.answerRetryableAfterBatchFrames(1);
        await assertKeeps(client.getMany(KEYS), new Map([["k0", "v"]]), RetryableError);
      },
      { compress: true },
    );
  });

  for (const target of ["a proxy", "a cluster"] as const) {
    it(`${target}: a batch past its decompression budget throws DecompressionError whatever else failed`, async () => {
      const saved = maxMultiGetDecompressedBytes;
      await withServer(
        target,
        async (client, node) => {
          await client.setMany(Object.fromEntries(KEYS.map((key) => [key, "v".repeat(1000)])));
          setMaxMultiGetDecompressedBytesForTest(1500);
          node.answerRetryableAfterBatchFrames(1);
          await assert.rejects(client.getMany(KEYS), DecompressionError);
          setMaxMultiGetDecompressedBytesForTest(100_000);
          node.store.set("k0", CUT_SHORT);
          node.answerRetryableAfterBatchFrames(1);
          await assert.rejects(client.getMany(KEYS), DecompressionError);
        },
        { compress: true },
      ).finally(() => setMaxMultiGetDecompressedBytesForTest(saved));
    });
  }

  it("nothing to keep: a failure of the first frame stays bare", async () => {
    await withServer("a proxy", async (client, node) => {
      node.answerRetryableAfterBatchFrames(0);
      await Promise.all([
        assert.rejects(client.getMany(KEYS), RetryableError),
        assert.rejects(client.setMany(VALUES), RetryableError),
      ]);
    });
    await withServer("a cluster", async (client, node) => {
      node.dropMultiGetOnce();
      node.rejectLogins();
      await assert.rejects(client.getMany(KEYS), AuthenticationError);
    });
  });

  it("a cluster getMany that found nothing before the redial was rejected stays an AuthenticationError", async () => {
    await withServer("a cluster", async (client, node) => {
      node.dropMultiGetOnce(1);
      node.rejectLogins();
      await assert.rejects(client.getMany(KEYS), AuthenticationError);
    });
  });
});
