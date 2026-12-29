import { afterEach, describe, it } from "node:test";
import assert from "node:assert/strict";
import { ConnectionLostError, DiscoveryBusyError, NanocachedClient } from "../src/index.js";
import { HashRing } from "../src/hashRing.js";
import { startMockDiscovery, startMockNode } from "./mockServers.js";

const remainingName = "5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6";
const departedName = "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47";
const names = [remainingName, departedName];
const departedKey = keyOwnedBy(departedName);

const writes: Array<[string, (client: NanocachedClient) => Promise<unknown>]> = [
  ["set", (client) => client.set(departedKey, "v")],
  ["delete", (client) => client.delete(departedKey)],
  ["incr", (client) => client.incr(departedKey)],
  ["touch", (client) => client.touch(departedKey, 60)],
  ["putIfAbsent", (client) => client.putIfAbsent(departedKey, "v")],
];

const cleanups: Array<() => Promise<unknown>> = [];

afterEach(async () => {
  for (let cleanup = cleanups.pop(); cleanup !== undefined; cleanup = cleanups.pop()) await cleanup();
});

function keyOwnedBy(name: string): string {
  for (let i = 0; ; i++) {
    const key = `key-${i}`;
    if (new HashRing(names).owners(Buffer.from(key), 1)[0] === name) return key;
  }
}

async function startBusyDiscovery(): Promise<string> {
  const busy = await startMockDiscovery([]);
  busy.setWarmingUp(true);
  cleanups.push(() => busy.close());
  return busy.address;
}

async function startNode() {
  const node = await startMockNode();
  cleanups.push(() => node.close());
  return node;
}

async function startDiscovery(nodes: Array<{ name: string; address: string }>) {
  const discovery = await startMockDiscovery(nodes);
  cleanups.push(() => discovery.close());
  return discovery;
}

async function connect(discoveryPort: number, viaProxy = false): Promise<NanocachedClient> {
  const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discoveryPort }], viaProxy });
  cleanups.push(() => client.close());
  return client;
}

async function closed(condition: () => boolean): Promise<void> {
  const deadline = Date.now() + 5000;
  while (!condition()) {
    assert.ok(Date.now() < deadline, "the connection was not dropped in time");
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

describe("a member whose address now belongs to a busy discovery server", () => {
  for (const [label, write] of writes) {
    it(`${label} refreshes the node list and is routed to the remaining node when the address was listed at connect()`, async () => {
      const remaining = await startNode();
      const reused = await startBusyDiscovery();
      const discovery = await startDiscovery([
        { name: remainingName, address: remaining.address },
        { name: departedName, address: reused },
      ]);
      const client = await connect(discovery.port);
      discovery.setNodes([{ name: remainingName, address: remaining.address }]);
      const refreshes = discovery.listCount();

      await write(client);

      assert.equal(discovery.listCount() - refreshes, 1);
    });
  }

  it("set refreshes the node list and is routed to the remaining node when a redial meets it", async () => {
    const [remaining, departed] = [await startNode(), await startNode()];
    const reused = await startBusyDiscovery();
    const discovery = await startDiscovery([
      { name: remainingName, address: remaining.address },
      { name: departedName, address: departed.address },
    ]);
    const client = await connect(discovery.port);
    const member = (client as any).target.members.get(departedName);
    departed.dropConnections();
    await closed(() => member.connection.isClosed());
    member.address = reused;
    discovery.setNodes([{ name: remainingName, address: remaining.address }]);

    await client.set(departedKey, "v");

    assert.ok(remaining.store.has(departedKey));
  });

  it("set refreshes the node list and is routed to the remaining node when a refresh listed it", async () => {
    const remaining = await startNode();
    const reused = await startBusyDiscovery();
    const discovery = await startDiscovery([{ name: remainingName, address: remaining.address }]);
    const client = await connect(discovery.port);
    discovery.setNodes([
      { name: remainingName, address: remaining.address },
      { name: departedName, address: reused },
    ]);
    await (client as any).refreshNodeList();
    discovery.setNodes([{ name: remainingName, address: remaining.address }]);

    await client.set(departedKey, "v");

    assert.ok(remaining.store.has(departedKey));
  });

  it("a proxy-mode client pinned to it moves to another registered proxy", async () => {
    const [pinned, other] = [await startNode(), await startNode()];
    const reused = await startBusyDiscovery();
    const discovery = await startDiscovery([]);
    discovery.setProxies([{ name: "proxy-pinned", address: pinned.address }]);
    const client = await connect(discovery.port, true);
    const target = (client as any).target;
    discovery.setProxies([{ name: "proxy-other", address: other.address }]);
    pinned.dropConnections();
    await closed(() => target.connection.isClosed());
    target.address = reused;

    await client.set("k", "v");

    assert.equal(await client.get("k"), "v");
    assert.ok(other.store.has("k"));
  });

  it("an operation that meets it during the reconnect cooldown fails as a connection that was never used", async () => {
    const remaining = await startNode();
    const reused = await startBusyDiscovery();
    const discovery = await startDiscovery([
      { name: remainingName, address: remaining.address },
      { name: departedName, address: reused },
    ]);
    const client = await connect(discovery.port);

    const error = await client.set(departedKey, "v").then(
      () => assert.fail("expected set to reject while discovery still lists the address"),
      (reason: unknown) => reason,
    );

    assert.ok(error instanceof ConnectionLostError, String(error));
    assert.equal(error.requestWasSent, false);
    assert.match(error.message, /identif(y|ies) as a cache node/);
  });
});

describe("a proxy-mode client pinned to an address that now belongs to a node with another secret", () => {
  it("moves to another registered proxy", async () => {
    const [pinned, other] = [await startNode(), await startNode()];
    const guarded = await startMockNode({ requiredSecret: "another" });
    cleanups.push(() => guarded.close());
    const discovery = await startDiscovery([]);
    discovery.setProxies([{ name: "proxy-pinned", address: pinned.address }]);
    const client = await connect(discovery.port, true);
    const target = (client as any).target;
    discovery.setProxies([{ name: "proxy-other", address: other.address }]);
    pinned.dropConnections();
    await closed(() => target.connection.isClosed());
    target.address = guarded.address;

    await client.set("k", "v");

    assert.equal(await client.get("k"), "v");
    assert.ok(other.store.has("k"));
  });
});

describe("connect() when the only listed node is a busy discovery server", () => {
  it("reports busy", async () => {
    const reused = await startBusyDiscovery();
    const discovery = await startDiscovery([{ name: departedName, address: reused }]);

    await assert.rejects(connect(discovery.port), DiscoveryBusyError);
  });
});
