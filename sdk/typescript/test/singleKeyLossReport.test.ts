import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { ConnectionLostError, NanocachedClient } from "../src/index.js";
import { startMockDiscovery, startMockNode, type MockNode } from "./mockServers.js";

const MODES = ["cluster", "proxy"] as const;

const WRITES: Array<[string, (client: NanocachedClient) => Promise<unknown>]> = [
  ["set", (client) => client.set("k", "v")],
  ["delete", (client) => client.delete("k")],
  ["touch", (client) => client.touch("k", 30)],
  ["getAndTouch", (client) => client.getAndTouch("k", 30)],
];

async function waitFor(condition: () => boolean, what: string): Promise<void> {
  for (let i = 0; i < 500; i++) {
    if (condition()) return;
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  throw new Error(`timed out waiting for ${what}`);
}

async function withOnlyServer(
  mode: (typeof MODES)[number],
  run: (client: NanocachedClient, server: MockNode) => Promise<void>,
): Promise<void> {
  const server = await startMockNode();
  const listed = [{ name: "server-1", address: server.address }];
  const discovery = await startMockDiscovery(mode === "cluster" ? listed : []);
  if (mode === "proxy") discovery.setProxies(listed);
  try {
    const client = await NanocachedClient.connect({
      addresses: [{ host: "127.0.0.1", port: discovery.port }],
      viaProxy: mode === "proxy",
      disableReconnectCooldown: true,
    });
    try {
      await run(client, server);
    } finally {
      await client.close();
    }
  } finally {
    await Promise.all([discovery.close(), server.close().catch(() => {})]);
  }
}

async function requestWasSentOf(call: Promise<unknown>): Promise<boolean> {
  try {
    await call;
  } catch (error) {
    assert.ok(error instanceof ConnectionLostError, `want ConnectionLostError, got ${String(error)}`);
    return error.requestWasSent;
  }
  throw new Error("the call succeeded");
}

describe("what a single-key write says about a server it lost (issue #2564)", () => {
  for (const mode of MODES) {
    for (const [name, write] of WRITES) {
      it(`${mode}: ${name} is reported as sent when the server received it and the resend could not connect`, () =>
        withOnlyServer(mode, async (client, server) => {
          server.goSilentAfterHandshake();
          const wasSent = requestWasSentOf(write(client));
          await waitFor(() => server.silentHeld() === 1, "the frame to reach the server");
          await server.close();
          assert.equal(await wasSent, true);
        }));

      it(`${mode}: ${name} is reported as not sent when neither attempt could connect`, () =>
        withOnlyServer(mode, async (client, server) => {
          await server.close();
          await waitFor(() => server.openConnectionCount() === 0, "the connection to close");
          await new Promise((resolve) => setTimeout(resolve, 50));
          assert.equal(await requestWasSentOf(write(client)), false);
        }));
    }
  }
});
