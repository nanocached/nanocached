import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { NanocachedClient } from "../src/index.js";
import type { Connection } from "../src/connection.js";
import { NotAdmittedError, WriteOrder, type WriteCall } from "../src/writeOrder.js";
import { startMockNode, type MockNode } from "./mockServers.js";

const DEFAULT = Buffer.alloc(0);
const NS = Buffer.from("ns");
const KEYS = [Buffer.from("k")];

function followUpState(order: WriteOrder, call: WriteCall): { state: string; settled: Promise<void> | undefined } {
  const { ready, blocked, settled } = order.sortFollowUp(call, DEFAULT, KEYS, [0]);
  assert.equal(order.admits(call, "node", DEFAULT, KEYS)(), ready.length === 1);
  return { state: ready.length === 1 ? "sent" : blocked.length === 1 ? "held" : "dropped", settled };
}

describe("a follow-up is held or dropped by what later calls did", () => {
  const set = (order: WriteOrder): WriteCall => order.begin(DEFAULT, KEYS, true);
  const rounds: Array<{
    name: string;
    begin: (order: WriteOrder) => WriteCall;
    first?: boolean;
    state: string;
    wrote: boolean;
    after: string;
  }> = [
    { name: "write", begin: set, state: "held", wrote: true, after: "dropped" },
    { name: "write that wrote nothing", begin: set, state: "held", wrote: false, after: "sent" },
    {
      name: "write that began before the earlier one was answered",
      begin: set,
      first: true,
      state: "sent",
      wrote: true,
      after: "sent",
    },
    { name: "touch that keeps the key", begin: (o) => o.begin(DEFAULT, KEYS, false), state: "sent", wrote: true, after: "sent" },
    { name: "other key", begin: (o) => o.begin(DEFAULT, [Buffer.from("x")], true), state: "sent", wrote: true, after: "sent" },
    { name: "same key of another namespace", begin: (o) => o.begin(NS, KEYS, true), state: "sent", wrote: true, after: "sent" },
    { name: "clear", begin: (o) => o.beginClear(DEFAULT), state: "held", wrote: true, after: "dropped" },
    { name: "clear of another namespace", begin: (o) => o.beginClear(NS), state: "sent", wrote: true, after: "sent" },
    { name: "clear of every namespace", begin: (o) => o.beginClear(undefined), state: "held", wrote: true, after: "dropped" },
  ];

  for (const round of rounds) {
    it(round.name, { timeout: 5000 }, async () => {
      const order = new WriteOrder();
      const earlier = set(order);
      let later: WriteCall;
      if (round.first) {
        later = round.begin(order);
        earlier.settle(true);
      } else {
        earlier.settle(true);
        later = round.begin(order);
      }
      const { state, settled } = followUpState(order, earlier);
      assert.equal(state, round.state);
      later.settle(round.wrote);
      await settled;
      assert.equal(followUpState(order, earlier).state, round.after);
      later.release();
      earlier.release();
      assert.equal(order.size, 0);
    });
  }

  it("a background leg that ends first does not decide its call", () => {
    const order = new WriteOrder();
    const earlier = set(order);
    earlier.settle(true);
    const later = set(order);
    later.retain();
    later.release();
    assert.equal(followUpState(order, earlier).state, "held");
    later.settle(false);
    assert.equal(followUpState(order, earlier).state, "sent");
    later.release();
    earlier.release();
    assert.equal(order.size, 0);
  });
});

describe("a request that is not admitted", () => {
  async function withConnection(test: (connection: Connection, node: MockNode) => Promise<void>): Promise<void> {
    const node = await startMockNode();
    const [host, port] = node.address.split(":");
    const client = await NanocachedClient.connect({ addresses: [{ host, port: Number(port) }] });
    try {
      await test((client as unknown as { target: { connection: Connection } }).target.connection, node);
    } finally {
      await client.close();
      await node.close();
    }
  }

  it("is not sent and leaves the connection open", { timeout: 5000 }, async () => {
    await withConnection(async (connection, node) => {
      await assert.rejects(
        connection.set("k", "old", 0, DEFAULT, () => false),
        NotAdmittedError,
      );
      await connection.set("k", "new");
      assert.equal(node.setCount(), 1);
      assert.equal(node.store.get("k")?.toString(), "new");
    });
  });

  it("is checked again before a retryable answer is resent", { timeout: 5000 }, async () => {
    await withConnection(async (connection, node) => {
      node.answerRetryableTimes(1);
      const answers = [true, false];
      await assert.rejects(
        connection.set("k", "old", 0, DEFAULT, () => answers.shift()!),
        NotAdmittedError,
      );
      assert.equal(node.setCount(), 1);
      assert.equal(node.store.has("k"), false);
    });
  });
});
