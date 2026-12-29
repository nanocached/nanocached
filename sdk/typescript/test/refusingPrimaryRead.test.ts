import { afterEach, describe, it } from "node:test";
import assert from "node:assert/strict";
import { AlreadyClosedError, NanocachedClient, PartialWrongNodeError, WrongNodeError } from "../src/index.js";
import { HashRing } from "../src/hashRing.js";
import { startMockDiscovery, startMockNode, type MockNode } from "./mockServers.js";

const names = ["5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6", "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47"];
const KEY = "k";
const readPaths: Array<[string, number | undefined]> = [
  ["get", undefined],
  ["hedged get", 10_000],
];

const cleanups: Array<() => Promise<void>> = [];

afterEach(async () => {
  for (let cleanup = cleanups.pop(); cleanup !== undefined; cleanup = cleanups.pop()) await cleanup();
});

const closing = new Map<MockNode, Promise<void>>();

function closeNode(node: MockNode): Promise<void> {
  const closed = closing.get(node) ?? node.close();
  closing.set(node, closed);
  return closed;
}

function ownersOf(key: string): string[] {
  return new HashRing(names).owners(Buffer.from(key), 2);
}

async function start(readHedgeAfterMs?: number) {
  const nodes = new Map<string, MockNode>();
  for (const name of names) {
    const node = await startMockNode();
    cleanups.push(() => closeNode(node));
    nodes.set(name, node);
  }
  const discovery = await startMockDiscovery(
    names.map((name) => ({ name, address: nodes.get(name)!.address })),
    { replication: 2 },
  );
  cleanups.push(() => discovery.close());
  const client = await NanocachedClient.connect({
    addresses: [{ host: "127.0.0.1", port: discovery.port }],
    readHedgeAfterMs,
  });
  cleanups.push(() => client.close());
  await client.set(KEY, "v");
  await new Promise((resolve) => setTimeout(resolve, 300));
  const [primary, replica] = ownersOf(KEY).map((name) => nodes.get(name)!);
  return { client, discovery, primary, replica };
}

function refuseGets(node: MockNode, times: number): void {
  for (let i = 0; i < times; i++) node.answerWrongNodeOnce();
}

async function getManyRefusal(client: NanocachedClient): Promise<unknown> {
  const error = await client.getMany([KEY]).then(
    () => assert.fail("expected getMany to reject"),
    (reason: unknown) => reason,
  );
  assert.ok(error instanceof PartialWrongNodeError, String(error));
  return error.partialValues;
}

describe("a primary that still answers W after the refresh", () => {
  for (const [path, readHedgeAfterMs] of readPaths) {
    it(`${path}: reads the replica`, async () => {
      const { client, discovery, primary, replica } = await start(readHedgeAfterMs);
      refuseGets(primary, 2);
      const lists = discovery.listCount();

      assert.equal(await client.get(KEY), "v");

      assert.equal(discovery.listCount() - lists, 1);
      assert.deepEqual([primary.getCount(), replica.getCount()], [2, 1]);
    });

    it(`${path}: fails as wrong-node when the replica answers W too`, async () => {
      const { client, primary, replica } = await start(readHedgeAfterMs);
      refuseGets(primary, 2);
      refuseGets(replica, 1);

      await assert.rejects(client.get(KEY), WrongNodeError);
    });

    it(`${path}: fails as wrong-node when the replica is unreachable`, async () => {
      const { client, primary, replica } = await start(readHedgeAfterMs);
      refuseGets(primary, 2);
      await closeNode(replica);

      await assert.rejects(client.get(KEY), WrongNodeError);
    });
  }

  const reads: Array<[string, (client: NanocachedClient) => Promise<unknown>]> = [
    ["get", (client) => client.get(KEY)],
    ["getMany", (client) => client.getMany([KEY])],
  ];
  for (const [name, read] of reads) {
    it(`${name}: fails as closed when close() ends the read of the replica`, async () => {
      const { client, primary, replica } = await start();
      refuseGets(primary, 2);
      primary.answerMultiWrongNodeTimes(KEY, 2);
      replica.goSilentAfterHandshake();
      const rejected = assert.rejects(read(client), AlreadyClosedError);
      for (const deadline = Date.now() + 5000; replica.silentHeld() === 0;) {
        assert.ok(Date.now() < deadline, "the replica was never asked");
        await new Promise((resolve) => setTimeout(resolve, 1));
      }

      await client.close();

      await rejected;
    });
  }

  it("getMany: reads the replica", async () => {
    const { client, primary } = await start();
    let other = "other";
    while (ownersOf(other)[0] === ownersOf(KEY)[0]) other += "x";
    await client.set(other, "o");
    primary.answerMultiWrongNodeTimes(KEY, 2);

    assert.deepEqual(Object.fromEntries(await client.getMany([KEY, other])), { [KEY]: "v", [other]: "o" });
  });

  it("getMany: fails as wrong-node when the replica answers W too", async () => {
    const { client, primary, replica } = await start();
    primary.answerMultiWrongNodeTimes(KEY, 2);
    replica.answerMultiWrongNodeTimes(KEY, 1);

    assert.deepEqual(await getManyRefusal(client), new Map());
  });

  it("getMany: fails as wrong-node when the replica is unreachable", async () => {
    const { client, primary, replica } = await start();
    primary.answerMultiWrongNodeTimes(KEY, 2);
    await closeNode(replica);

    assert.deepEqual(await getManyRefusal(client), new Map());
  });
});
