import { afterEach, describe, it } from "node:test";
import assert from "node:assert/strict";
import { AuthenticationError, NanocachedClient } from "../src/index.js";
import { startMockDiscovery, startMockNode } from "./mockServers.js";

const cleanups: Array<() => Promise<unknown>> = [];

afterEach(async () => {
  for (let cleanup = cleanups.pop(); cleanup !== undefined; cleanup = cleanups.pop()) await cleanup();
});

async function startProxy(options?: { requiredSecret: string }) {
  const proxy = await startMockNode(options);
  cleanups.push(() => proxy.close());
  return proxy;
}

async function pause(ms: number): Promise<void> {
  await new Promise((resolve) => setTimeout(resolve, ms));
}

const LONGER_THAN_THE_FORCED_REFRESH_INTERVAL_MS = 300;

async function clientWhosePinnedProxyNowRejectsItsSecret(reconnectCooldownMs: number) {
  const pinned = await startProxy();
  const discovery = await startMockDiscovery([]);
  cleanups.push(() => discovery.close());
  discovery.setProxies([{ name: "proxy-pinned", address: pinned.address }]);
  const client = await NanocachedClient.connect({
    addresses: [{ host: "127.0.0.1", port: discovery.port }],
    viaProxy: true,
    reconnectCooldownMs,
  });
  cleanups.push(() => client.close());
  await client.set("k", "before");

  pinned.rejectLogins();
  pinned.dropConnections();
  const deadline = Date.now() + 5000;
  while (!(client as any).target.connection.isClosed()) {
    assert.ok(Date.now() < deadline, "the connection was not dropped in time");
    await pause(5);
  }
  return { client, discovery, pinned };
}

async function rejectionOf(operation: Promise<unknown>): Promise<unknown> {
  return operation.then(
    () => assert.fail("expected the operation to reject"),
    (reason: unknown) => reason,
  );
}

describe("a proxy-mode client whose pinned proxy rejects its secret on the redial", () => {
  it("moves to another registered proxy", async () => {
    const { client, discovery } = await clientWhosePinnedProxyNowRejectsItsSecret(30_000);
    const other = await startProxy();
    discovery.setProxies([{ name: "proxy-other", address: other.address }]);

    await client.set("k", "after");

    assert.equal(await client.get("k"), "after");
    assert.equal(other.store.get("k")?.toString(), "after");
  });

  for (const [label, concurrent] of [
    ["one after another", false],
    ["at once", true],
  ] as const) {
    it(`fetches the roster and dials the other proxies once per reconnect cooldown for requests made ${label}`, async () => {
      const { client, discovery, pinned } = await clientWhosePinnedProxyNowRejectsItsSecret(30_000);
      const others = [await startProxy({ requiredSecret: "other" }), await startProxy({ requiredSecret: "other" })];
      discovery.setProxies([
        { name: "proxy-pinned", address: pinned.address },
        { name: "proxy-b", address: others[0].address },
        { name: "proxy-c", address: others[1].address },
      ]);
      const fetches = discovery.listProxiesCount();
      const pinnedDials = pinned.connectionCount();

      const errors: unknown[] = [];
      for (let round = 0; round < 2; round++) {
        if (concurrent) {
          errors.push(...(await Promise.all(Array.from({ length: 10 }, () => rejectionOf(client.get("k"))))));
        } else {
          for (let i = 0; i < 10; i++) errors.push(await rejectionOf(client.get("k")));
        }
        await pause(LONGER_THAN_THE_FORCED_REFRESH_INTERVAL_MS);
      }

      assert.deepEqual(
        errors.map((error) => (error as Error).name),
        Array.from({ length: 20 }, () => "AuthenticationError"),
      );
      assert.ok(errors.every((error) => error instanceof AuthenticationError));
      assert.deepEqual(
        {
          rosterFetches: discovery.listProxiesCount() - fetches,
          pinnedDials: pinned.connectionCount() - pinnedDials,
          otherDials: others.map((other) => other.connectionCount()),
        },
        { rosterFetches: 1, pinnedDials: 1, otherDials: [1, 1] },
      );
    });
  }

  it("dials the proxy once per reconnect cooldown when it is the only one registered", async () => {
    const { client, discovery, pinned } = await clientWhosePinnedProxyNowRejectsItsSecret(30_000);
    const fetches = discovery.listProxiesCount();
    const pinnedDials = pinned.connectionCount();

    for (let i = 0; i < 10; i++) assert.ok((await rejectionOf(client.get("k"))) instanceof AuthenticationError);

    assert.deepEqual(
      { rosterFetches: discovery.listProxiesCount() - fetches, pinnedDials: pinned.connectionCount() - pinnedDials },
      { rosterFetches: 1, pinnedDials: 1 },
    );
  });

  it("moves to a proxy registered during the cooldown when the redial came too soon after a refresh to start another", async () => {
    const { client, discovery, pinned } = await clientWhosePinnedProxyNowRejectsItsSecret(30_000);
    await (client as any).maybeRefreshNodeList({ force: true });
    assert.ok((await rejectionOf(client.get("k"))) instanceof AuthenticationError);
    const other = await startProxy();
    discovery.setProxies([
      { name: "proxy-pinned", address: pinned.address },
      { name: "proxy-other", address: other.address },
    ]);

    await pause(LONGER_THAN_THE_FORCED_REFRESH_INTERVAL_MS);
    await client.set("k", "after");

    assert.equal(other.store.get("k")?.toString(), "after");
  });

  it("moves to a proxy registered meanwhile once the reconnect cooldown has ended", async () => {
    const reconnectCooldownMs = 100;
    const { client, discovery, pinned } = await clientWhosePinnedProxyNowRejectsItsSecret(reconnectCooldownMs);
    assert.ok((await rejectionOf(client.get("k"))) instanceof AuthenticationError);
    const other = await startProxy();
    discovery.setProxies([
      { name: "proxy-pinned", address: pinned.address },
      { name: "proxy-other", address: other.address },
    ]);
    assert.ok((await rejectionOf(client.get("k"))) instanceof AuthenticationError);

    await pause(reconnectCooldownMs + LONGER_THAN_THE_FORCED_REFRESH_INTERVAL_MS);
    await client.set("k", "after");

    assert.equal(other.store.get("k")?.toString(), "after");
  });
});
