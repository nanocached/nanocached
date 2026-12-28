import { describe, it, type TestContext } from "node:test";
import assert from "node:assert/strict";
import { ConnectionLostError, NanocachedClient, WrongNodeError } from "../src/index.js";
import { HashRing } from "../src/hashRing.js";
import { startMockDiscovery, startMockNode, type MockNode } from "./mockServers.js";

const [PRIMARY, REPLICA, ADDED] = [
  "5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6",
  "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47",
  "a9e1c3d5-2f4b-4a6c-8e0d-1b3c5d7e9f20",
];
const REFRESH_INTERVAL_MS = 250;

interface Internals {
  target: { members: Map<string, { connection: { set: () => unknown; delete: () => unknown } }> };
  maybeRefreshNodeList(options: { force: boolean }): Promise<void>;
}

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function keyOwnedFirstBy(name: string): string {
  const rings = [new HashRing([PRIMARY, REPLICA]), new HashRing([PRIMARY, ADDED])];
  for (let i = 0; ; i++) if (rings.every((ring) => ring.owners(Buffer.from(`k${i}`), 2)[0] === name)) return `k${i}`;
}

async function startScene(t: TestContext, fireAndForgetReplicas: boolean) {
  const cleanups: Array<() => Promise<void>> = [];
  t.after(async () => {
    for (const cleanup of cleanups) await cleanup().catch(() => {});
  });
  const [primary, replica, added] = await Promise.all([startMockNode(), startMockNode(), startMockNode()]);
  for (const node of [primary, replica, added]) cleanups.unshift(() => node.close());
  const listed = (name: string, node: MockNode) => ({ name, address: node.address });
  const discovery = await startMockDiscovery([listed(PRIMARY, primary), listed(REPLICA, replica)], { replication: 2 });
  cleanups.unshift(() => discovery.close());
  const client = await NanocachedClient.connect({
    addresses: [{ host: "127.0.0.1", port: discovery.port }],
    fireAndForgetReplicas,
  });
  cleanups.unshift(() => client.close());
  await delay(REFRESH_INTERVAL_MS);
  const key = keyOwnedFirstBy(PRIMARY);
  for (const node of [primary, replica, added]) node.store.set(key, Buffer.from("1"));
  const internals = client as unknown as Internals;
  return {
    client,
    internals,
    key,
    primary,
    replica,
    added,
    replaceReplica: () => discovery.setNodes([listed(PRIMARY, primary), listed(ADDED, added)]),
  };
}

interface Leg {
  name: string;
  sends: "set" | "delete";
  want: string | undefined;
  losesPrimary?: boolean;
  write: (client: NanocachedClient, key: string) => Promise<unknown>;
}

const legs: Leg[] = [
  { name: "set", sends: "set", want: "2", write: (c, k) => c.set(k, "2") },
  { name: "delete whose primary is lost", sends: "delete", want: undefined, losesPrimary: true, write: (c, k) => c.delete(k) },
  { name: "incr", sends: "set", want: "2", write: (c, k) => c.incr(k) },
  { name: "conditional set", sends: "set", want: "2", write: (c, k) => c.replaceIfPresent(k, "2") },
  {
    name: "conditional delete",
    sends: "delete",
    want: undefined,
    write: async (c, k) => {
      const read = await c.getWithToken(k);
      assert.equal(await c.deleteIfMatches(k, read!.token), true);
    },
  },
];

describe("the outcome of a replica leg", { concurrency: 8 }, () => {
  for (const fireAndForget of [false, true]) {
    for (const leg of legs) {
      const run = async (t: TestContext, fail: (scene: Awaited<ReturnType<typeof startScene>>) => Promise<never>) => {
        const scene = await startScene(t, fireAndForget);
        if (leg.losesPrimary) scene.primary.refuseConnections();
        const { connection } = scene.internals.target.members.get(REPLICA)!;
        t.mock.method(connection, leg.sends, () => fail(scene));
        const written = leg.write(scene.client, scene.key);
        if (leg.losesPrimary) await assert.rejects(written);
        else await written;
        await delay(fireAndForget ? 2 * REFRESH_INTERVAL_MS : 0);
        return { failures: scene.client.stats().replicaWriteFailures, added: scene.added.store.get(scene.key)?.toString() };
      };
      const name = `${leg.name}${fireAndForget ? ", in the background" : ""}`;

      it(`counts a leg whose connection fails: ${name}`, { timeout: 20_000 }, async (t) => {
        const outcome = await run(t, async () => {
          throw new ConnectionLostError("lost");
        });
        assert.deepEqual(outcome, { failures: 1, added: "1" });
      });

      it(`follows up a refused leg: ${name}`, { timeout: 20_000 }, async (t) => {
        const outcome = await run(t, async ({ replaceReplica }) => {
          replaceReplica();
          await delay(REFRESH_INTERVAL_MS);
          throw new WrongNodeError();
        });
        assert.deepEqual(outcome, { failures: 1, added: leg.want });
      });

      it(`follows up a leg to a node that left the list: ${name}`, { timeout: 20_000 }, async (t) => {
        const outcome = await run(t, async ({ replaceReplica, internals }) => {
          replaceReplica();
          await delay(REFRESH_INTERVAL_MS);
          await internals.maybeRefreshNodeList({ force: true });
          throw new ConnectionLostError("lost");
        });
        assert.deepEqual(outcome, { failures: 1, added: leg.want });
      });

      it(`does not count a bug as a failed leg: ${name}`, { timeout: 20_000 }, async (t) => {
        t.mock.method(console, "warn", () => {});
        const outcome = await run(t, async () => {
          throw new TypeError("bug");
        });
        assert.deepEqual(outcome, { failures: 0, added: "1" });
      });
    }
  }

  it("keeps the address of a lost primary from every other server", { timeout: 20_000 }, async (t) => {
    const { client, key, primary } = await startScene(t, false);
    primary.refuseConnections();
    const bind = await startMockNode({ port: primary.port }).then(
      async (node) => {
        await node.close();
        return "bound";
      },
      (error: NodeJS.ErrnoException) => error.code,
    );
    assert.equal(bind, "EADDRINUSE");
    await assert.rejects(client.delete(key), ConnectionLostError);
  });

  it("leaves out an awaited leg a later write of another caller overtook", { timeout: 20_000 }, async (t) => {
    const { client, key, primary, replica } = await startScene(t, true);
    primary.refuseConnections();
    replica.answerRetryableTimes(1);
    const deleted = client.delete(key).catch(() => {});
    while (client.stats().transientRetries === 0) await delay(1);
    await client.set(key, "2").catch(() => {});
    await deleted;
    assert.equal(replica.store.get(key)?.toString(), "2");
    assert.equal(client.stats().replicaWriteFailures, 0);
  });
});
