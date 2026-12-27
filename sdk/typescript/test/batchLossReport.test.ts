import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { createServer, type AddressInfo } from "node:net";
import {
  AlreadyClosedError,
  ConnectionLostError,
  NanocachedClient,
  PartialConnectionLostError,
  PartialServerTooOldError,
  PartialWrongNodeError,
  RetryableError,
} from "../src/index.js";
import { MAX_BATCH_KEYS } from "../src/client.js";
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

describe("getManyAndTouch(keys, 0) keeps the values of the frames answered before a failing one (issue #2605)", () => {
  const KEYS = Array.from({ length: MAX_BATCH_KEYS + 1 }, (_, i) => `k${i}`);
  const CONSUMED = KEYS.slice(0, MAX_BATCH_KEYS);

  async function withFailingServer(
    viaProxy: boolean,
    answeredFrames: number,
    failure: MultiTouchFailure,
    run: (client: NanocachedClient) => Promise<void>,
  ): Promise<void> {
    const node = await startMockNode();
    for (const key of KEYS) node.store.set(key, Buffer.from("v"));
    node.failMultiTouchAfter(answeredFrames, failure);
    const discovery = await startMockDiscovery([]);
    discovery.setProxies([{ name: "proxy", address: node.address }]);
    try {
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: viaProxy ? discovery.port : node.port }],
        viaProxy,
      });
      try {
        await run(client);
      } finally {
        await client.close();
      }
    } finally {
      await discovery.close();
      await node.close();
    }
  }

  async function assertKeepsConsumed(
    call: Promise<unknown>,
    PartialError: typeof PartialConnectionLostError | typeof PartialServerTooOldError,
    { cause, value = "v" }: { cause?: typeof RetryableError | typeof AlreadyClosedError; value?: string | Buffer } = {},
  ): Promise<void> {
    await assert.rejects(call, (error: unknown) => {
      assert.ok(error instanceof PartialError, String(error));
      assert.deepEqual(error.partialValues, new Map(CONSUMED.map((key) => [key, value])));
      if (cause) assert.ok(error.cause instanceof cause, String(error.cause));
      return true;
    });
  }

  for (const viaProxy of [true, false]) {
    const target = viaProxy ? "a proxy" : "a single node";

    it(`${target} answering R to a later frame`, async () => {
      await withFailingServer(viaProxy, 1, "R", (client) =>
        assertKeepsConsumed(client.getManyAndTouch(KEYS, 0), PartialConnectionLostError, { cause: RetryableError }),
      );
    });

    it(`${target} answering En to a later frame`, async () => {
      await withFailingServer(viaProxy, 1, "En", (client) =>
        assertKeepsConsumed(client.getManyAndTouch(KEYS, 0), PartialServerTooOldError),
      );
    });
  }

  it("the raw-bytes form keeps them too", async () => {
    await withFailingServer(true, 1, "R", (client) =>
      assertKeepsConsumed(client.getManyAndTouchBytes(KEYS, 0), PartialConnectionLostError, {
        cause: RetryableError,
        value: Buffer.from("v"),
      }),
    );
  });

  it("the client closed before a later frame could be resent", async () => {
    await withFailingServer(true, 1, "R", async (client) => {
      const kept = assertKeepsConsumed(client.getManyAndTouch(KEYS, 0), PartialConnectionLostError, {
        cause: AlreadyClosedError,
      });
      await waitFor(() => client.stats().transientRetries === 1, "the first R");
      await Promise.all([kept, client.close()]);
    });
  });

  it("nothing to keep: R to the first frame, or to a touchMany, stays a bare RetryableError", async () => {
    await withFailingServer(true, 0, "R", async (client) => {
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
