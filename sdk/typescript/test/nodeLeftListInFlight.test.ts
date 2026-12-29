import { afterEach, describe, it } from "node:test";
import assert from "node:assert/strict";
import { connect, createServer, type AddressInfo, type Socket } from "node:net";
import { ConnectionLostError, NanocachedClient } from "../src/index.js";
import { Connection, REQUEST_TIMEOUT_TUNING } from "../src/connection.js";
import { startMockDiscovery, startMockNode, type MockNode } from "./mockServers.js";

const DEPARTING = "5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6";
const SUCCESSOR = "a9e1c3d5-2f4b-4a6c-8e0d-1b3c5d7e9f20";
const FORCED_REFRESH_WINDOW_MS = 250;

interface DepartingNode {
  address: string;
  framesStarting(command: string): number;
  answerWrongNode(): void;
  answer(reply: string): void;
  closedByTheClient(): boolean;
  close(): Promise<void>;
}

async function startDepartingNode(): Promise<DepartingNode> {
  const frames: string[] = [];
  const sockets: Socket[] = [];
  let closedByTheClient = false;
  const server = createServer((socket) => {
    const first = sockets.length === 0;
    sockets.push(socket);
    let buffer = Buffer.alloc(0);
    socket.on("error", () => {});
    socket.on("close", () => {
      if (first) closedByTheClient = true;
    });
    socket.on("data", (chunk: Buffer) => {
      buffer = Buffer.concat([buffer, chunk]);
      for (;;) {
        const lf = buffer.indexOf(0x0a);
        if (lf === -1) return;
        const parts = buffer.subarray(0, lf).toString("ascii").split(" ");
        const bodyLength =
          parts[0] === "A" || parts[0] === "G" ? Number(parts[1]) : parts[0] === "i" ? Number(parts[1]) + Number(parts[2]) : NaN;
        if (Number.isNaN(bodyLength)) {
          socket.destroy();
          return;
        }
        if (buffer.length < lf + 1 + bodyLength) return;
        buffer = buffer.subarray(lf + 1 + bodyLength);
        if (parts[0] === "A") socket.write("On\n");
        else if (first) frames.push(parts[0]);
      }
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  return {
    address: `127.0.0.1:${(server.address() as AddressInfo).port}`,
    framesStarting: (command) => frames.filter((frame) => frame === command).length,
    answerWrongNode: () => {
      for (let i = 0; i < frames.length; i++) sockets[0].write("W\n");
    },
    answer: (reply) => {
      sockets[0].write(reply);
    },
    closedByTheClient: () => closedByTheClient,
    close: () =>
      new Promise((resolve) => {
        for (const socket of sockets) socket.destroy();
        server.close(() => resolve());
      }),
  };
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

async function settledWithin(promise: Promise<unknown>, ms: number): Promise<boolean> {
  return Promise.race([promise.then(() => true), delay(ms).then(() => false)]);
}

async function failureOf(call: Promise<unknown>, what: string): Promise<ConnectionLostError> {
  try {
    await within(call, what);
  } catch (error) {
    assert.ok(error instanceof ConnectionLostError, `want ConnectionLostError, got ${String(error)}`);
    return error;
  }
  throw new Error(`${what} succeeded`);
}

const cleanups: Array<() => Promise<void>> = [];
const defaultTimeoutMs = REQUEST_TIMEOUT_TUNING.timeoutMs;

afterEach(async () => {
  REQUEST_TIMEOUT_TUNING.timeoutMs = defaultTimeoutMs;
  for (let cleanup = cleanups.pop(); cleanup !== undefined; cleanup = cleanups.pop()) await within(cleanup(), "a cleanup");
});

async function clusterWhoseOnlyNodeLeaves(): Promise<{
  client: NanocachedClient;
  departing: DepartingNode;
  successor: MockNode;
  refreshOntoTheSuccessor: () => Promise<void>;
}> {
  const departing = await startDepartingNode();
  cleanups.push(() => departing.close());
  const successor = await startMockNode();
  cleanups.push(() => successor.close().catch(() => {}));
  const discovery = await startMockDiscovery([{ name: DEPARTING, address: departing.address }], { replication: 1 });
  cleanups.push(() => discovery.close().catch(() => {}));
  const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }] });
  cleanups.push(async () => {
    if (!client.isClosed()) await client.close();
  });
  await delay(FORCED_REFRESH_WINDOW_MS);
  successor.store.set("ctr", Buffer.from("41"));
  return {
    client,
    departing,
    successor,
    refreshOntoTheSuccessor: async () => {
      discovery.setNodes([{ name: SUCCESSOR, address: successor.address }]);
      await (client as unknown as { maybeRefreshNodeList(options: { force: boolean }): Promise<void> }).maybeRefreshNodeList({
        force: true,
      });
    },
  };
}

describe("a request in flight on a node that a refresh drops from the list (issue #2711)", () => {
  it("an incr reads the departing node's W and runs once on the new owner", async () => {
    const { client, departing, successor, refreshOntoTheSuccessor } = await clusterWhoseOnlyNodeLeaves();

    const incr = client.incr("ctr");
    incr.catch(() => {});
    await waitFor(() => departing.framesStarting("i") === 1, "the incr to reach the departing node");
    await refreshOntoTheSuccessor();
    await delay(100);
    assert.equal(
      departing.closedByTheClient(),
      false,
      "the refresh closed the connection while the incr was waiting for its reply",
    );
    departing.answerWrongNode();

    assert.equal(await within(incr, "incr"), 42);
    assert.equal(departing.framesStarting("i"), 1);
    assert.equal(successor.incrCount(), 1);
    await waitFor(() => departing.closedByTheClient(), "the client to close the connection of the node that left");
  });

  it("a get ahead of an incr is rerouted at once and the incr still reads its W", async () => {
    const { client, departing, successor, refreshOntoTheSuccessor } = await clusterWhoseOnlyNodeLeaves();

    const get = client.get("other");
    get.catch(() => {});
    await waitFor(() => departing.framesStarting("G") === 1, "the get to reach the departing node");
    const incr = client.incr("ctr");
    incr.catch(() => {});
    await waitFor(() => departing.framesStarting("i") === 1, "the incr to reach the departing node");
    await refreshOntoTheSuccessor();

    assert.equal(await within(get, "get"), null);
    assert.equal(await settledWithin(incr, 100), false, "incr settled before the departing node answered");
    departing.answerWrongNode();

    assert.equal(await within(incr, "incr"), 42);
    assert.equal(successor.incrCount(), 1);
    await waitFor(() => departing.closedByTheClient(), "the client to close the connection of the node that left");
  });

  it("the refresh closes the connection when only requests that can be sent again wait on it", async () => {
    const { client, departing, refreshOntoTheSuccessor } = await clusterWhoseOnlyNodeLeaves();

    const get = client.get("other");
    get.catch(() => {});
    await waitFor(() => departing.framesStarting("G") === 1, "the get to reach the departing node");
    await refreshOntoTheSuccessor();

    await waitFor(() => departing.closedByTheClient(), "the client to close the connection of the node that left");
    assert.equal(await within(get, "get"), null);
  });

  it("close() ends an incr still waiting on a node that left", async () => {
    const { client, departing, successor, refreshOntoTheSuccessor } = await clusterWhoseOnlyNodeLeaves();

    const incr = client.incr("ctr");
    incr.catch(() => {});
    await waitFor(() => departing.framesStarting("i") === 1, "the incr to reach the departing node");
    await refreshOntoTheSuccessor();
    await within(client.close(), "close");

    const failure = await failureOf(incr, "incr");
    assert.equal(failure.requestWasSent, true);
    assert.equal(successor.incrCount(), 0);
    await waitFor(() => departing.closedByTheClient(), "the client to close the connection of the node that left");
  });

  it("an incr on a node that left and never answers ends at the request timeout", async () => {
    REQUEST_TIMEOUT_TUNING.timeoutMs = 300;
    const { client, departing, successor, refreshOntoTheSuccessor } = await clusterWhoseOnlyNodeLeaves();

    const incr = client.incr("ctr");
    incr.catch(() => {});
    await waitFor(() => departing.framesStarting("i") === 1, "the incr to reach the departing node");
    await refreshOntoTheSuccessor();

    const failure = await failureOf(incr, "incr");
    assert.equal(failure.requestTimedOut, true, `want the request timeout, got ${failure.message}`);
    assert.equal(successor.incrCount(), 0);
    await waitFor(() => departing.closedByTheClient(), "the client to close the connection of the node that left");
  });

  it("an incr that the node that left answers with a result stays outcome unknown", async () => {
    const { client, departing, successor, refreshOntoTheSuccessor } = await clusterWhoseOnlyNodeLeaves();

    const incr = client.incr("ctr");
    incr.catch(() => {});
    await waitFor(() => departing.framesStarting("i") === 1, "the incr to reach the departing node");
    await refreshOntoTheSuccessor();
    departing.answer("I 2\n42");

    const failure = await failureOf(incr, "incr");
    assert.equal(failure.requestWasSent, true);
    assert.equal(failure.requestTimedOut, false);
    assert.equal(successor.incrCount(), 0);
    await waitFor(() => departing.closedByTheClient(), "the client to close the connection of the node that left");
  });

  it("a read repair in flight does not keep the connection of a node that left open", async () => {
    let received = 0;
    const accepted: Socket[] = [];
    const server = createServer((socket) => {
      accepted.push(socket);
      socket.on("error", () => {});
      socket.on("data", (chunk: Buffer) => {
        received += chunk.length;
      });
    });
    cleanups.push(
      () =>
        new Promise((resolve) => {
          for (const socket of accepted) socket.destroy();
          server.close(() => resolve());
        }),
    );
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const socket = connect((server.address() as AddressInfo).port, "127.0.0.1");
    await new Promise<void>((resolve) => socket.once("connect", resolve));
    const connection = new Connection(socket);
    cleanups.push(async () => connection.close());

    const repair = connection.cas("k", Buffer.from("v"), { kind: "absent" }, 60, undefined, false);
    repair.catch(() => {});
    await waitFor(() => received > 0, "the repair to reach the node");
    connection.closeAfterUnrepeatableReplies();

    const failure = await failureOf(repair, "the repair");
    assert.equal(failure.requestTimedOut, false);
    assert.equal(connection.isClosed(), true);
  });
});
