import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { createServer, type AddressInfo } from "node:net";
import { ConnectionLostError, NanocachedClient, PartialConnectionLostError } from "../src/index.js";
import { MAX_BATCH_KEYS } from "../src/client.js";
import { HashRing } from "../src/hashRing.js";
import { startMockDiscovery, startMockNode, unreachablePort, type MockNode } from "./mockServers.js";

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
