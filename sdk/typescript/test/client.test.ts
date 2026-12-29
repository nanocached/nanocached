import { afterEach, describe, it, mock } from "node:test";
import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { createServer, Socket, type Server } from "node:net";
import { inspect } from "node:util";
import {
  AlreadyClosedError,
  AuthenticationError,
  CompressionIncompatibleError,
  ConnectionLostError,
  contentDigest,
  CounterOutOfRangeError,
  DecompressionError,
  DiscoveryBusyError,
  NanocachedClient,
  NanocachedError,
  NotNumericError,
  PartialConnectionLostError,
  PartialServerTooOldError,
  PartialWrongNodeError,
  RetryableError,
  ServerTooOldError,
  WrongNodeError,
} from "../src/index.js";
import { HashRing } from "../src/hashRing.js";
import {
  FIRE_AND_FORGET_TUNING,
  HEDGE_READ_TUNING,
  KEEPALIVE_TUNING,
  MAX_BATCH_KEYS,
  READ_REPAIR_TUNING,
  readRepairRecheckWaitMs,
  resolveReconnectCooldownMs,
} from "../src/client.js";
import { Connection, REQUEST_TIMEOUT_TUNING, wasRejectedByServer } from "../src/connection.js";
import { ServerRejectedError } from "../src/errors.js";
import { MAX_REQUEST_BYTES, MULTI_GET_TUNING } from "../src/protocol.js";
import { maxMultiGetDecompressedBytes, setMaxMultiGetDecompressedBytesForTest } from "../src/compression.js";
import {
  revivablePort,
  startMockDiscovery,
  startMockNode,
  unreachablePort,
  type MockDiscovery,
  type MockNode,
} from "./mockServers.js";

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/** Polls until `condition` holds — used to wait for the client to notice a
 * server-side FIN without hardcoding a sleep long enough to be flaky. */
async function waitFor(condition: () => boolean, what: string): Promise<void> {
  for (let i = 0; i < 200; i++) {
    if (condition()) return;
    await delay(5);
  }
  throw new Error(`timed out waiting for ${what}`);
}

describe("NanocachedClient against a single node", () => {
  it("round-trips set/get/delete", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.set("greeting", "hello");
        assert.equal(await client.get("greeting"), "hello");

        assert.equal(await client.delete("greeting"), true);
        assert.equal(await client.get("greeting"), null);
        assert.equal(await client.delete("greeting"), false);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("handles binary keys/values and empty values via getBytes", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        const key = Uint8Array.from([1, 2, 3]);
        const value = Uint8Array.from([0, 255, 10]);
        await client.set(key, value);
        assert.deepEqual(await client.getBytes(key), Buffer.from(value));

        await client.set("empty", "");
        assert.deepEqual(await client.getBytes("empty"), Buffer.alloc(0));
        assert.equal(await client.get("empty"), "");
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("get() strictly decodes UTF-8, rejecting a value that isn't valid UTF-8", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        // A lone continuation byte is never valid UTF-8 on its own.
        const invalid = Uint8Array.from([0xff]);
        await client.set("garbage", invalid);

        assert.deepEqual(await client.getBytes("garbage"), Buffer.from(invalid));
        await assert.rejects(client.get("garbage"), TypeError);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("keeps a leading U+FEFF in a value read back as a string", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        const value = "\uFEFFabc";
        await client.set("bom", value);
        assert.deepEqual(await client.getBytes("bom"), Buffer.from([0xef, 0xbb, 0xbf, 0x61, 0x62, 0x63]));
        assert.equal(await client.get("bom"), value);
        assert.equal((await client.getMany(["bom"])).get("bom"), value);
        assert.equal(await client.getAndTouch("bom", 60), value);
        assert.equal((await client.getManyAndTouch(["bom"], 60)).get("bom"), value);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("stores with a TTL and rejects invalid TTLs before writing", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.set("k", "v", 60);
        assert.equal(await client.get("k"), "v");

        await assert.rejects(client.set("k", "v", -1), RangeError);
        // The rejected set must not have poisoned the shared connection.
        assert.equal(await client.get("k"), "v");
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("rejects a string with a lone surrogate instead of sending U+FFFD for it", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        // Both would be encoded as the same U+FFFD key, so one write would
        // answer for the other; a value or a namespace would be rewritten.
        await assert.rejects(client.set("x\ud800", "A"), RangeError);
        await assert.rejects(client.get("x\ud801"), RangeError);
        await assert.rejects(client.delete("x\ud800"), RangeError);
        await assert.rejects(client.set("k", "v\udc00"), RangeError);
        await assert.rejects(client.setMany({ k: "v\udc00" }), RangeError);
        await assert.rejects(client.setMany({ ["x\ud800"]: "v" }), RangeError);
        assert.throws(() => client.namespace("n\ud800"), RangeError);

        // Well-formed text, including a surrogate pair, still goes through
        // and the rejected calls left the shared connection alone.
        await client.set("k\u{1F600}", "v\u{1F600}");
        assert.equal(await client.get("k\u{1F600}"), "v\u{1F600}");
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("rejects an empty key before writing, without poisoning the shared connection", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await assert.rejects(client.get(""), RangeError);
        await assert.rejects(client.set("", "v"), RangeError);
        await assert.rejects(client.delete(""), RangeError);

        // None of the rejected calls above wrote anything to the shared,
        // pipelined connection — a concurrent valid call on it must still
        // succeed normally, and no reconnect should have happened.
        await client.set("k", "v");
        const results = await Promise.all([
          client.get("k"),
          client.set("", "poison-attempt").catch((error) => error),
          client.get("k"),
        ]);
        assert.equal(results[0], "v");
        assert.ok(results[1] instanceof RangeError);
        assert.equal(results[2], "v");
        assert.equal(node.connectionCount(), 1, "an empty-key rejection triggered a reconnect");
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("ttlSeconds 0 (the default) means no expiry", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.set("no-ttl-explicit", "v", 0);
        await client.set("no-ttl-default", "v");
        assert.equal(await client.get("no-ttl-explicit"), "v");
        assert.equal(await client.get("no-ttl-default"), "v");
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("rejects a ttlSeconds beyond Number.MAX_SAFE_INTEGER before any I/O", async () => {
    // Regression: Number.isInteger(1e21) is true but `${1e21}` serializes
    // as "1e+21" — a non-decimal TTL field the server's parser can't read,
    // which would close the connection with no reply and take every other
    // in-flight pipelined request on it down too. Must be rejected
    // synchronously by the SDK before anything is written.
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await assert.rejects(client.set("k", "v", 1e21), RangeError);
        // Rejected before any I/O — the key was never written.
        assert.equal(node.store.has("k"), false);

        // Still usable afterward — none of the above touched the wire.
        await client.set("k", "v");
        assert.equal(await client.get("k"), "v");
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("pipelines concurrent requests on one connection", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await Promise.all(Array.from({ length: 20 }, (_, i) => client.set(`key-${i}`, `value-${i}`)));
        const values = await Promise.all(Array.from({ length: 20 }, (_, i) => client.get(`key-${i}`)));
        values.forEach((value, i) => assert.equal(value, `value-${i}`));
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("authenticates with a shared secret", async () => {
    const node = await startMockNode({ requiredSecret: "s3cret" });
    try {
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: node.port }],
        authSecret: "s3cret",
      });
      try {
        await client.set("k", "v");
        assert.equal(await client.get("k"), "v");
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("keeps the secret out of a logged client", async () => {
    const node = await startMockNode({ requiredSecret: "s3cret" });
    try {
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: node.port }],
        authSecret: "s3cret",
      });
      const print = (value: unknown): string => inspect(value, { depth: Infinity });
      try {
        assert.match(print(client), /NanocachedClient/);
        assert.doesNotMatch(print(client), /s3cret/);
        assert.doesNotMatch(print({ store: { client } }), /s3cret/);
        assert.doesNotMatch(print(Object.assign({}, client)), /s3cret/);
      } finally {
        await client.close();
      }
      assert.doesNotMatch(print(client), /s3cret/);
    } finally {
      await node.close();
    }
  });

  it("reports a missing secret differently from a wrong one", async () => {
    const node = await startMockNode({ requiredSecret: "s3cret" });
    try {
      // Both shapes are matchable as AuthenticationError (issue #47
      // item 5), not just by message.
      await assert.rejects(
        NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] }),
        (error: unknown) => error instanceof AuthenticationError && /requires authentication/.test(error.message),
      );
      await assert.rejects(
        NanocachedClient.connect({
          addresses: [{ host: "127.0.0.1", port: node.port }],
          authSecret: "wrong",
        }),
        (error: unknown) => error instanceof AuthenticationError && /authentication failed/.test(error.message),
      );
    } finally {
      await node.close();
    }
  });

  it("propagates WrongNodeError in single mode (no discovery to refresh from)", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        node.answerWrongNodeOnce();
        await assert.rejects(client.get("k"), WrongNodeError);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("rejects use after close, while close itself stays idempotent", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      await client.close();
      assert.equal(client.isClosed(), true);
      await assert.rejects(client.get("k"), AlreadyClosedError);
      await assert.rejects(client.set("k", "v"), AlreadyClosedError);
      await assert.rejects(client.delete("k"), AlreadyClosedError);
    } finally {
      await node.close();
    }
  });

  it("warns exactly once on a second close(), while staying idempotent", async () => {
    const node = await startMockNode();
    const warn = mock.method(console, "warn", () => {});
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      await client.close();
      await client.close();
      await client.close();

      const messages = warn.mock.calls.map((call) => String(call.arguments[0]));
      const closeWarnings = messages.filter((message) => message.includes("close() called again on an already-closed client"));
      assert.equal(closeWarnings.length, 2, JSON.stringify(messages));
      assert.equal(client.isClosed(), true);
    } finally {
      warn.mock.restore();
      await node.close();
    }
  });

  it("warns when connect() is called again for an address with an open connection", async () => {
    const node = await startMockNode();
    const warn = mock.method(console, "warn", () => {});
    try {
      const first = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        const second = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
        try {
          const messages = warn.mock.calls.map((call) => String(call.arguments[0]));
          assert.ok(
            messages.some((message) => message.includes("was close() forgotten?")),
            `expected a forgotten-close warning, got: ${JSON.stringify(messages)}`,
          );
        } finally {
          await second.close();
        }
      } finally {
        await first.close();
      }
    } finally {
      warn.mock.restore();
      await node.close();
    }
  });

  it("does not warn when connect() follows an awaited close() to the same address (issue #478)", async () => {
    // close() must not resolve before the socket's "close" event has
    // released the open-target bookkeeping; otherwise the documented
    // `await client.close()` then `connect()` sequence trips the guard.
    const node = await startMockNode();
    const warn = mock.method(console, "warn", () => {});
    try {
      const first = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      await first.set("k", "v");
      await first.close();
      const second = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        const messages = warn.mock.calls.map((call) => String(call.arguments[0]));
        assert.deepEqual(
          messages.filter((message) => message.includes("was close() forgotten?")),
          [],
          `unexpected forgotten-close warning: ${JSON.stringify(messages)}`,
        );
      } finally {
        await second.close();
      }
    } finally {
      warn.mock.restore();
      await node.close();
    }
  });
});

describe("NanocachedClient value compression (value compression)", () => {
  it("does not touch the wire format when compress is off (the default)", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        const value = "x".repeat(1000);
        await client.set("k", value);
        assert.deepEqual(node.store.get("k"), Buffer.from(value, "utf8"));
        assert.equal(await client.get("k"), value);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("compresses a value at or above compressionThreshold and decompresses it back", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: node.port }],
        compress: true,
        compressionThreshold: 64,
      });
      try {
        const value = "x".repeat(1000);
        await client.set("k", value);

        const stored = node.store.get("k")!;
        assert.equal(stored[0], 0x01, "expected the DEFLATE marker byte on the wire");
        assert.ok(stored.length < value.length, "a highly repetitive value must actually shrink on the wire");

        assert.equal(await client.get("k"), value);
        assert.deepEqual(await client.getBytes("k"), Buffer.from(value, "utf8"));
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("getWithToken's digest is computed from the raw (marker-prefixed) wire bytes, not the decompressed value (issue #141)", async () => {
    // The critical CAS/compression correctness point: the server never
    // decompresses, so the digest it would compute for a `k`/`x`
    // `<cond>` is over the marker-prefixed wire bytes — computing it from
    // the decompressed value instead would silently produce a digest that
    // never matches the server's, breaking every CAS call under
    // compression.
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: node.port }],
        compress: true,
        compressionThreshold: 64,
      });
      try {
        const value = "x".repeat(1000);
        await client.set("k", value);

        const stored = node.store.get("k")!;
        assert.equal(stored[0], 0x01, "expected the DEFLATE marker byte on the wire");

        const result = await client.getWithToken("k");
        assert.ok(result !== null);
        // The returned value is the ordinary decompressed one...
        assert.deepEqual(result.value, Buffer.from(value, "utf8"));
        // ...but the token must hash the raw wire bytes (marker included),
        // exactly what the mock server's own `k`/`x` digest evaluation
        // hashes — never the decompressed value.
        assert.equal(result.token, contentDigest(stored));
        assert.notEqual(result.token, contentDigest(Buffer.from(value, "utf8")), "must not hash the decompressed value");

        // And a replace() using that token must actually succeed against
        // the (compression-aware) mock server, proving the two agree.
        assert.equal(await client.replace("k", result.token, "replacement"), true);
        assert.equal(await client.get("k"), "replacement");
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("a CAS write goes through the same compression pipeline as set (issue #141)", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: node.port }],
        compress: true,
        compressionThreshold: 64,
      });
      try {
        const value = "y".repeat(1000);
        assert.equal(await client.putIfAbsent("k", value), true);

        const stored = node.store.get("k")!;
        assert.equal(stored[0], 0x01, "a new CAS-written value must be compressed exactly like set's own");
        assert.ok(stored.length < Buffer.from(value, "utf8").length);

        // A plain get (no CAS involved) must be able to decompress it —
        // proving the wire bytes are a well-formed compressed value, not
        // raw uncompressed bytes with a stray marker.
        assert.equal(await client.get("k"), value);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("rejects an oversized value before compression, even if it would compress under the cap", async () => {
    // Regression (issue #47 audit item 3): the request-size cap must be
    // checked against the *original* value, matching Python's set() —
    // not the compressed frame, which a highly repetitive value can
    // shrink well under MAX_REQUEST_BYTES even though the uncompressed
    // value the caller asked to store never could have fit the server's
    // own request cap.
    const { MAX_REQUEST_BYTES } = await import("../src/protocol.js");
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: node.port }],
        compress: true,
        compressionThreshold: 16,
      });
      try {
        const oversized = Buffer.alloc(MAX_REQUEST_BYTES + 1000, "a"); // DEFLATE-friendly
        await assert.rejects(client.set("k", oversized), RangeError);
        // Rejected before any I/O — the key was never written.
        assert.equal(node.store.has("k"), false);

        // Still usable afterward — none of the above touched the wire.
        await client.set("k", "v");
        assert.equal(await client.get("k"), "v");
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("sends a key+value exactly at the cap: the cap is on the value before the marker byte is added (issue #1546)", async () => {
    const { MAX_REQUEST_BYTES } = await import("../src/protocol.js");
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: node.port }],
        compress: true,
      });
      try {
        const atCap = randomBytes(MAX_REQUEST_BYTES - 1); // key "z" + value = MAX_REQUEST_BYTES; incompressible
        await client.set("z", atCap);
        assert.deepEqual(Buffer.from((await client.getBytes("z")) as Uint8Array), atCap);

        // One byte more is still refused, before any I/O.
        await assert.rejects(client.set("y", Buffer.concat([atCap, Buffer.from([0])])), RangeError);
        assert.equal(node.store.has("y"), false);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("setManyBytes with an at-cap value stores the whole batch rather than throwing after a sub-frame was stored (issue #1546)", async () => {
    const { MAX_REQUEST_BYTES } = await import("../src/protocol.js");
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: node.port }],
        compress: true,
      });
      try {
        const atCap = randomBytes(MAX_REQUEST_BYTES - 1);
        await client.setManyBytes({ a: Buffer.from("1"), b: Buffer.from("2"), z: atCap });
        assert.deepEqual(Buffer.from((await client.getBytes("a")) as Uint8Array), Buffer.from("1"));
        assert.deepEqual(Buffer.from((await client.getBytes("b")) as Uint8Array), Buffer.from("2"));
        assert.deepEqual(Buffer.from((await client.getBytes("z")) as Uint8Array), atCap);

        // A pair over the cap fails the eager check, with nothing of the batch stored.
        node.store.clear();
        await assert.rejects(
          client.setManyBytes({ a: Buffer.from("1"), b: Buffer.from("2"), z: Buffer.concat([atCap, Buffer.from([0])]) }),
          RangeError,
        );
        assert.equal(node.store.size, 0);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("leaves a value below compressionThreshold unmarked-but-prefixed on the wire", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: node.port }],
        compress: true,
        compressionThreshold: 256,
      });
      try {
        await client.set("k", "short");
        const stored = node.store.get("k")!;
        assert.deepEqual(stored, Buffer.concat([Buffer.from([0x00]), Buffer.from("short", "utf8")]));
        assert.equal(await client.get("k"), "short");
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("passes incompressible data through unmarked-but-prefixed rather than bloating it", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: node.port }],
        compress: true,
        compressionThreshold: 16,
      });
      try {
        const value = randomBytes(512);
        await client.set("k", value);
        const stored = node.store.get("k")!;
        assert.deepEqual(stored, Buffer.concat([Buffer.from([0x00]), value]));
        assert.deepEqual(await client.getBytes("k"), value);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("rejects a value written by a compress-disabled client with a clear error, not silent corruption", async () => {
    const node = await startMockNode();
    try {
      const writer = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        // A legacy/uncompressed writer's value whose first byte happens to
        // collide with the DEFLATE marker (0x01) — value compression's
        // documented hazard of enabling compress against a keyspace other
        // clients still touch without it.
        await writer.set("k", Uint8Array.from([0x01, 2, 3, 4]));
      } finally {
        await writer.close();
      }

      const reader = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: node.port }],
        compress: true,
      });
      try {
        await assert.rejects(() => reader.getBytes("k"), /decompress|marker/);
      } finally {
        await reader.close();
      }
    } finally {
      await node.close();
    }
  });
});

// Reaches into the client's internals to observe when it has processed a
// server-side FIN — there is deliberately no public API for this, and the
// tests must not proceed before the close event has fired.
function singleConnectionClosed(client: NanocachedClient): boolean {
  return (client as any).target.connection.isClosed();
}
function memberConnectionClosed(client: NanocachedClient, name: string): boolean {
  return (client as any).target.members.get(name).connection.isClosed();
}

describe("NanocachedClient discovery addresses", () => {
  const names = ["5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6", "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47"];

  it("rejects when addresses is empty", async () => {
    await assert.rejects(NanocachedClient.connect({ addresses: [] }), /needs a non-empty addresses list/);
  });

  it("connects through the second address when the first is unreachable", async () => {
    const node = await startMockNode();
    const discovery = await startMockDiscovery([{ name: names[0], address: node.address }]);
    const deadPort = unreachablePort();
    try {
      const client = await NanocachedClient.connect({
        addresses: [
          { host: "127.0.0.1", port: deadPort },
          { host: "127.0.0.1", port: discovery.port },
        ],
      });
      try {
        assert.equal((client as unknown as { url: string }).url, `127.0.0.1:${discovery.port}`);
        await client.set("k", "v");
        assert.equal(await client.get("k"), "v");
      } finally {
        await client.close();
      }
    } finally {
      await Promise.all([discovery.close(), node.close()]);
    }
  });

  it("skips a warming-up discovery server and uses the next address", async () => {
    const node = await startMockNode();
    const [warming, healthy] = await Promise.all([
      startMockDiscovery([{ name: names[0], address: node.address }]),
      startMockDiscovery([{ name: names[0], address: node.address }]),
    ]);
    warming.setWarmingUp(true);
    try {
      const client = await NanocachedClient.connect({
        addresses: [
          { host: "127.0.0.1", port: warming.port },
          { host: "127.0.0.1", port: healthy.port },
        ],
      });
      try {
        assert.equal((client as unknown as { url: string }).url, `127.0.0.1:${healthy.port}`);
        await client.set("k", "v");
        assert.equal(await client.get("k"), "v");
      } finally {
        await client.close();
      }
    } finally {
      await Promise.all([warming.close(), healthy.close(), node.close()]);
    }
  });

  it("rejects with DiscoveryBusyError when every address is warming up", async () => {
    const [first, second] = await Promise.all([startMockDiscovery([]), startMockDiscovery([])]);
    first.setWarmingUp(true);
    second.setWarmingUp(true);
    try {
      await assert.rejects(
        NanocachedClient.connect({
          addresses: [
            { host: "127.0.0.1", port: first.port },
            { host: "127.0.0.1", port: second.port },
          ],
        }),
        DiscoveryBusyError,
      );
    } finally {
      await Promise.all([first.close(), second.close()]);
    }
  });

  it("warns when multiple addresses resolve to a single pinned node", async () => {
    const node = await startMockNode();
    const deadPort = unreachablePort();
    const warn = mock.method(console, "warn", () => {});
    try {
      const client = await NanocachedClient.connect({
        addresses: [
          { host: "127.0.0.1", port: node.port },
          { host: "127.0.0.1", port: deadPort },
        ],
      });
      await client.close();

      const messages = warn.mock.calls.map((call) => String(call.arguments[0]));
      assert.ok(
        messages.some((message) => message.includes("pinned to that single server")),
        `expected a pinned-node warning, got: ${JSON.stringify(messages)}`,
      );
    } finally {
      warn.mock.restore();
      await node.close();
    }
  });

  it("does not warn when a single address intentionally targets a node", async () => {
    const node = await startMockNode();
    const warn = mock.method(console, "warn", () => {});
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      await client.close();
      assert.equal(warn.mock.calls.length, 0, JSON.stringify(warn.mock.calls.map((c) => c.arguments)));
    } finally {
      warn.mock.restore();
      await node.close();
    }
  });

  it("refreshes the node list through the next address when the first stops answering", async () => {
    const [nodeA, nodeB] = await Promise.all([startMockNode(), startMockNode()]);
    const nodes = [
      { name: names[0], address: nodeA.address },
      { name: names[1], address: nodeB.address },
    ];
    const [primary, standby] = await Promise.all([startMockDiscovery(nodes), startMockDiscovery(nodes)]);
    try {
      const client = await NanocachedClient.connect({
        addresses: [
          { host: "127.0.0.1", port: primary.port },
          { host: "127.0.0.1", port: standby.port },
        ],
      });
      try {
        const key = "some-key";
        await client.set(key, "v");

        // The primary discovery restarts into its grace period; the next
        // forced refresh (triggered by a W answer) must fall through to
        // the standby and still let the retry succeed.
        primary.setWarmingUp(true);
        const ring = new HashRing(names);
        const owner = ring.route(Buffer.from(key)) === names[0] ? nodeA : nodeB;
        owner.answerWrongNodeOnce();

        assert.equal(await client.get(key), "v");
      } finally {
        await client.close();
      }
    } finally {
      await Promise.all([primary.close(), standby.close(), nodeA.close(), nodeB.close()]);
    }
  });
});

describe("NanocachedClient reconnect-on-use", () => {
  it("transparently reconnects after the server closes an idle connection", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.set("k", "v");

        // Simulate the server's 30s idle timeout: a clean server-side FIN.
        node.dropConnections();
        await waitFor(() => singleConnectionClosed(client), "the client to see the FIN");

        assert.equal(await client.get("k"), "v");
        assert.equal(node.connectionCount(), 2);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("authenticates again when the client is used through a Proxy", async () => {
    const node = await startMockNode({ requiredSecret: "s3cret" });
    try {
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: node.port }],
        authSecret: "s3cret",
      });
      try {
        node.dropConnections();
        await waitFor(() => singleConnectionClosed(client), "the client to see the FIN");

        const wrapped = new Proxy(client, {});
        await wrapped.set("k", "v");
        assert.equal(await wrapped.get("k"), "v");
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("shares one reconnect between concurrent requests", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.set("k", "v");
        node.dropConnections();
        await waitFor(() => singleConnectionClosed(client), "the client to see the FIN");

        const values = await Promise.all(Array.from({ length: 10 }, () => client.get("k")));
        for (const value of values) assert.equal(value, "v");
        assert.equal(node.connectionCount(), 2, "concurrent requests dialed more than one reconnect");
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("a mismatched response kind poisons the connection and the next request redials", async () => {
    // A well-formed response of the wrong kind (`S` answering a G) means
    // the request/response streams are off by one; reusing the connection
    // would answer every later request with the previous one's response.
    // The connection is poisoned; the next request transparently redials.
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.set("k", "v");
        node.answerStoredToGetOnce();
        await assert.rejects(client.get("k"), /does not match the request/);

        assert.equal(await client.get("k"), "v");
        assert.equal(node.connectionCount(), 2);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("connecting to a silent server fails within the deadline", async () => {
    // A server that accepts the TCP connection but never answers the
    // handshake (a blackholed address behaves the same way) must fail
    // the connect within the deadline instead of hanging.
    const { createServer } = await import("node:net");
    const accepted = new Set<import("node:net").Socket>();
    const silent = createServer((socket) => {
      // Keep the socket paused (never read, never answer) — but track it,
      // since an unread FIN never surfaces and server.close() would wait
      // on it forever.
      accepted.add(socket);
      socket.on("error", () => {});
    });
    const port = await new Promise<number>((resolve) => {
      silent.listen(0, "127.0.0.1", () => {
        resolve((silent.address() as { port: number }).port);
      });
    });
    try {
      const { connectAndIdentify } = await import("../src/identify.js");
      await assert.rejects(
        connectAndIdentify({ host: "127.0.0.1", port, connectDeadlineMs: 100 }),
        /no response from server within/,
      );
    } finally {
      for (const socket of accepted) socket.destroy();
      await new Promise<void>((resolve) => silent.close(() => resolve()));
    }
  });

  it("rejects a discovery node list whose count is not a plain decimal integer", async () => {
    // Tenth-pass follow-up (2026-09-04): identify.ts parsed the `N` header
    // and entry lengths with bare Number() + Number.isInteger, which
    // accepts "+1", " 1" and "1e0" — protocol.ts's parseStrictInteger
    // (digits only, safe-integer range) now applies here too.
    const { createServer } = await import("node:net");
    const sockets = new Set<import("node:net").Socket>();
    // (" 1" is already caught earlier by the header's field-count check.)
    for (const badCount of ["+1", "1e0"]) {
      const server = createServer((socket) => {
        sockets.add(socket);
        socket.on("error", () => {});
        let buffer = "";
        socket.on("data", (chunk: Buffer) => {
          buffer += chunk.toString("latin1");
          for (;;) {
            const lf = buffer.indexOf("\n");
            if (lf === -1) return;
            const parts = buffer.slice(0, lf).split(" ");
            if (parts[0] === "A") {
              const secretLength = Number(parts[1]);
              if (buffer.length < lf + 1 + secretLength) return;
              buffer = buffer.slice(lf + 1 + secretLength);
              socket.write(parts[2] === "T" ? "OdT\n" : "Od\n");
            } else if (parts[0] === "L") {
              buffer = buffer.slice(lf + 1);
              socket.write(`N ${badCount} 1\n`);
            } else {
              buffer = buffer.slice(lf + 1);
            }
          }
        });
      });
      const port = await new Promise<number>((resolve) => {
        server.listen(0, "127.0.0.1", () => resolve((server.address() as { port: number }).port));
      });
      try {
        const { connectAndIdentify } = await import("../src/identify.js");
        await assert.rejects(
          connectAndIdentify({ host: "127.0.0.1", port, connectDeadlineMs: 2000 }),
          /invalid node count in discovery response/,
        );
      } finally {
        for (const socket of sockets) socket.destroy();
        sockets.clear();
        await new Promise<void>((resolve) => server.close(() => resolve()));
      }
    }
  });

  it("rejects a discovery node list entry with a zero-length name or address", async () => {
    // A zero-length name or address used to be accepted; the discovery
    // server's own parser and the Go and Python SDKs refuse it as a
    // protocol error.
    const { createServer } = await import("node:net");
    const sockets = new Set<import("node:net").Socket>();
    for (const entry of ["0 14\n127.0.0.1:7001\n", "2 0\nn1\n"]) {
      const server = createServer((socket) => {
        sockets.add(socket);
        socket.on("error", () => {});
        let buffer = "";
        socket.on("data", (chunk: Buffer) => {
          buffer += chunk.toString("latin1");
          for (;;) {
            const lf = buffer.indexOf("\n");
            if (lf === -1) return;
            const parts = buffer.slice(0, lf).split(" ");
            if (parts[0] === "A") {
              const secretLength = Number(parts[1]);
              if (buffer.length < lf + 1 + secretLength) return;
              buffer = buffer.slice(lf + 1 + secretLength);
              socket.write(parts[2] === "T" ? "OdT\n" : "Od\n");
            } else if (parts[0] === "L") {
              buffer = buffer.slice(lf + 1);
              socket.write(`N 1 1\n${entry}`);
            } else {
              buffer = buffer.slice(lf + 1);
            }
          }
        });
      });
      const port = await new Promise<number>((resolve) => {
        server.listen(0, "127.0.0.1", () => resolve((server.address() as { port: number }).port));
      });
      try {
        const { connectAndIdentify } = await import("../src/identify.js");
        await assert.rejects(
          connectAndIdentify({ host: "127.0.0.1", port, connectDeadlineMs: 2000 }),
          /invalid entry lengths in discovery response/,
        );
      } finally {
        for (const socket of sockets) socket.destroy();
        sockets.clear();
        await new Promise<void>((resolve) => server.close(() => resolve()));
      }
    }
  });

  it("shares one deadline budget across the dial and the handshake read, instead of a fresh one for each", async () => {
    // Regression (issue #47 audit item 3): the dial and the ack read used
    // to each get their own independent deadlineMs-long timer, so a dial
    // that ate most of the budget still left the read phase a full fresh
    // budget — up to ~2x the configured deadline overall. Simulate a slow
    // dial by stubbing performance.now to report a large jump right after
    // connectSocket resolves (the dial itself is still near-instant on
    // loopback; only the clock the deadline math reads from is fooled),
    // then assert the ack-read phase only gets what's left of the budget.
    const { createServer } = await import("node:net");
    const accepted = new Set<import("node:net").Socket>();
    const silent = createServer((socket) => {
      accepted.add(socket);
      socket.on("error", () => {});
    });
    const port = await new Promise<number>((resolve) => {
      silent.listen(0, "127.0.0.1", () => {
        resolve((silent.address() as { port: number }).port);
      });
    });
    const realNow = performance.now.bind(performance);
    let calls = 0;
    const nowMock = mock.method(performance, "now", () => {
      calls++;
      // Call #1 is identifyOnce's `startedAt`, taken before the dial;
      // every call after that (inside remainingDeadline, once the dial
      // has resolved) reports as if 450 of the 500ms budget were already
      // spent on it, leaving only ~50ms for the read phase.
      return calls === 1 ? realNow() : realNow() + 450;
    });
    try {
      const { connectAndIdentify } = await import("../src/identify.js");
      const started = process.hrtime.bigint();
      await assert.rejects(
        connectAndIdentify({ host: "127.0.0.1", port, connectDeadlineMs: 500 }),
        /no response from server within/,
      );
      const elapsedMs = Number(process.hrtime.bigint() - started) / 1_000_000;
      // A fresh, undoubled budget would wait close to another 500ms here;
      // a shared budget only has the ~50ms simulated remainder left.
      assert.ok(elapsedMs < 250, `expected the read phase to use only the remaining budget, took ${elapsedMs}ms`);
    } finally {
      nowMock.mock.restore();
      for (const socket of accepted) socket.destroy();
      await new Promise<void>((resolve) => silent.close(() => resolve()));
    }
  });

  it("remainingDeadline subtracts elapsed time from the shared budget, clamped at zero", async () => {
    const { remainingDeadline } = await import("../src/identify.js");
    // The clock is passed in: read it inside the function and a
    // millisecond ticking between the two reads makes 500 into 499.
    const now = performance.now();
    assert.equal(remainingDeadline(500, now, now), 500);
    assert.equal(remainingDeadline(500, now - 450, now), 50);
    assert.equal(remainingDeadline(500, now - 999_999, now), 0);
    // The default clock is the real one.
    assert.ok(remainingDeadline(500, now - 450) <= 50);
  });

  it("an `N` header with no newline fails promptly instead of buffering forever", async () => {
    // Regression for the unbounded-buffer-growth issue (issue #12
    // follow-up) on the discovery path: a malicious/corrupted discovery
    // server can send `N` and then withhold the header's terminating LF
    // forever. connectAndIdentify must detect this and fail long before
    // it has buffered anywhere near the server's willingness to stream.
    const discovery = await startMockDiscovery([]);
    try {
      discovery.answerUnterminatedListOnce();
      const { connectAndIdentify } = await import("../src/identify.js");
      await assert.rejects(
        connectAndIdentify({ host: "127.0.0.1", port: discovery.port }),
        /invalid node-list header|missing header terminator/,
      );
      assert.ok(
        discovery.unterminatedListBytesSent() < 64 * 1024,
        `client kept the connection open through ${discovery.unterminatedListBytesSent()} bytes without a newline`,
      );
    } finally {
      await discovery.close();
    }
  });

  it("a discovery `N` header whose byte after the marker is not a space is rejected", async () => {
    // `NX1 1\n` is not `N 1 1\n`: the byte after `N` was skipped unchecked.
    const discovery = await startMockDiscovery([{ name: "a", address: "127.0.0.1:1" }]);
    try {
      const { connectAndIdentify, connectAndListProxies } = await import("../src/identify.js");
      discovery.answerListHeaderOnce("NX1 1\n");
      await assert.rejects(connectAndIdentify({ host: "127.0.0.1", port: discovery.port }), /invalid node-list header/);
      discovery.setProxies([{ name: "p", address: "127.0.0.1:1" }]);
      discovery.answerListHeaderOnce("NX1\n");
      await assert.rejects(connectAndListProxies({ host: "127.0.0.1", port: discovery.port }), /invalid proxy-list header/);
    } finally {
      await discovery.close();
    }
  });

  it("a discovery list header with a high-bit byte is rejected", async () => {
    // 0xB1 decoded as "ascii" lost its high bit and read as "1", so
    // `N \xB1 1\n` passed as `N 1 1\n`.
    const discovery = await startMockDiscovery([{ name: "a", address: "127.0.0.1:1" }]);
    try {
      const { connectAndIdentify, connectAndListProxies } = await import("../src/identify.js");
      discovery.answerListHeaderOnce(Buffer.from([0x4e, 0x20, 0xb1, 0x20, 0x31, 0x0a]));
      await assert.rejects(connectAndIdentify({ host: "127.0.0.1", port: discovery.port }), /invalid node count/);
      discovery.setProxies([{ name: "p", address: "127.0.0.1:1" }]);
      discovery.answerListHeaderOnce(Buffer.from([0x4e, 0x20, 0xb1, 0x0a]));
      await assert.rejects(connectAndListProxies({ host: "127.0.0.1", port: discovery.port }), /invalid proxy count/);
    } finally {
      await discovery.close();
    }
  });

  it("an oversized node-list response fails instead of buffering unbounded memory", async () => {
    // Regression: bounds a malicious discovery server's memory pressure
    // with an aggregate cap on the whole `N ...` response (16 MiB),
    // independent of the per-field caps — this same constant is being
    // added to all six SDKs.
    const { createServer } = await import("node:net");
    const server = createServer((socket) => {
      socket.on("error", () => {});
      socket.on("data", (chunk: Buffer) => {
        const text = chunk.toString("ascii");
        if (text.startsWith("A ")) {
          socket.write("Od\n");
          return;
        }
        if (text.startsWith("L")) {
          // A well-formed, oversized `N` response: many entries each near
          // the per-field cap, adding up to comfortably past the 16 MiB
          // aggregate cap. Declared count is a lie relative to what's
          // actually sent — the client must bail out from the size alone,
          // well before needing all of it.
          const fieldLength = 64 * 1024; // MAX_NODE_FIELD_LENGTH
          const entryCount = 300; // ~300 * ~128 KiB > 16 MiB
          socket.write(`N ${entryCount} 1\n`);
          const name = Buffer.alloc(fieldLength, 0x61 /* 'a' */);
          const addr = Buffer.alloc(fieldLength, 0x62 /* 'b' */);
          const entry = Buffer.concat([Buffer.from(`${fieldLength} ${fieldLength}\n`), name, addr, Buffer.from("\n")]);
          for (let i = 0; i < entryCount; i++) {
            if (socket.destroyed) break;
            socket.write(entry);
          }
        }
      });
    });
    const port = await new Promise<number>((resolve) => {
      server.listen(0, "127.0.0.1", () => resolve((server.address() as { port: number }).port));
    });
    try {
      const { connectAndIdentify } = await import("../src/identify.js");
      await assert.rejects(connectAndIdentify({ host: "127.0.0.1", port }), /exceeds maximum size/);
    } finally {
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it("reassembles a large node-list response trickled in many small chunks (issue #423)", async () => {
    // Regression: readFrame used to re-concatenate the whole accumulated
    // buffer on every single onData chunk (O(n^2) total bytes copied as
    // the buffer grows) instead of accumulating chunks in an array like
    // connection.ts already does for value bodies. This doesn't assert on
    // timing (too flaky), just that a response split across many small
    // writes is still reassembled correctly by the array-accumulation
    // path.
    const { createServer } = await import("node:net");
    const entryCount = 200;
    let body = "";
    for (let i = 0; i < entryCount; i++) {
      const name = `node-${i}`;
      const address = `10.0.0.${i % 256}:700${i}`;
      body += `${name.length} ${address.length}\n${name}${address}\n`;
    }
    const full = Buffer.from(`N ${entryCount} 3\n${body}`, "ascii");
    const server = createServer((socket) => {
      socket.on("error", () => {});
      socket.on("data", (chunk: Buffer) => {
        const text = chunk.toString("ascii");
        if (text.startsWith("A ")) {
          socket.write("Od\n");
          return;
        }
        if (text.startsWith("L")) {
          let offset = 0;
          const sendNext = () => {
            if (socket.destroyed || offset >= full.length) return;
            const end = Math.min(offset + 37, full.length);
            socket.write(full.subarray(offset, end));
            offset = end;
            setImmediate(sendNext);
          };
          sendNext();
        }
      });
    });
    const port = await new Promise<number>((resolve) => {
      server.listen(0, "127.0.0.1", () => resolve((server.address() as { port: number }).port));
    });
    try {
      const { connectAndIdentify } = await import("../src/identify.js");
      const result = await connectAndIdentify({ host: "127.0.0.1", port });
      assert.equal(result.kind, "cluster");
      if (result.kind === "cluster") {
        assert.equal(result.replication, 3);
        assert.equal(result.nodes.length, entryCount);
        assert.equal(result.nodes[0].name, "node-0");
        assert.equal(result.nodes[0].address, "10.0.0.0:7000");
        assert.equal(result.nodes[entryCount - 1].name, `node-${entryCount - 1}`);
        assert.equal(result.nodes[entryCount - 1].address, `10.0.0.${(entryCount - 1) % 256}:700${entryCount - 1}`);
      }
    } finally {
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it("a malformed value length poisons the connection and the next request redials", async () => {
    // Regression for issue #8: a garbage `V <len>` header desyncs the
    // stream; the connection must be poisoned (never reused mid-frame)
    // so the next request transparently redials.
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.set("k", "v");
        node.answerMalformedValueOnce();
        await assert.rejects(client.get("k"), /invalid value length/);

        // The poisoned connection is replaced lazily; no stray bytes leak
        // into this response.
        assert.equal(await client.get("k"), "v");
        assert.equal(node.connectionCount(), 2);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("a `V` header with no newline poisons the connection promptly instead of buffering forever", async () => {
    // Regression for the unbounded-buffer-growth issue (issue #12
    // follow-up): a malicious/corrupted server can send `V` and then
    // withhold the header's terminating LF forever. The client must
    // detect this and poison the connection long before it has buffered
    // anywhere near the server's willingness to keep streaming.
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        node.answerUnterminatedValueOnce();
        await assert.rejects(client.get("k"), /invalid value length|missing header terminator/);

        // Detected quickly: nowhere near the mock's 512 KiB safety cap.
        assert.ok(
          node.unterminatedValueBytesSent() < 64 * 1024,
          `client kept the connection open through ${node.unterminatedValueBytesSent()} bytes without a newline`,
        );

        // The poisoned connection is replaced lazily; the next request
        // transparently redials.
        await client.set("k", "v");
        assert.equal(await client.get("k"), "v");
        assert.equal(node.connectionCount(), 2);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("a value length with a leading '+' poisons the connection and the next request redials (issue #462)", async () => {
    // Regression for issue #462: a `V <len>` header whose length carries a
    // leading `+` used to parse fine (`Number("+5")` === 5) instead of
    // being rejected as the malformed grammar it is — same poison-and-
    // redial contract as any other malformed value length.
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.set("k", "v");
        node.answerPlusSignValueLengthOnce();
        await assert.rejects(client.get("k"), /invalid value length/);

        // The poisoned connection is replaced lazily; no stray bytes leak
        // into this response.
        assert.equal(await client.get("k"), "v");
        assert.equal(node.connectionCount(), 2);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("an incr counter body with a high-bit byte poisons the connection", async () => {
    // 0xB5 decoded as "ascii" lost its high bit and read as "5".
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        node.answerMalformedIncrValueOnce(Buffer.from([0xb5]));
        await assert.rejects(client.incr("k", 1), /invalid incr value/);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("an incr counter body with a leading '+' poisons the connection and the next request redials (issue #462)", async () => {
    // Regression for issue #462: INCR's counter body grammar never allows
    // a leading `+` (unlike a length or a tag) — a body like "+5" used to
    // parse fine via bare `Number("+5")` instead of poisoning the
    // connection the way every other malformed response piece already
    // does.
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        node.answerMalformedIncrValueOnce();
        await assert.rejects(client.incr("k", 1), /invalid incr value/);

        // The poisoned connection is replaced lazily; the next request
        // transparently redials.
        await client.set("k", "v");
        assert.equal(await client.get("k"), "v");
        assert.equal(node.connectionCount(), 2);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("a refresh finishing after close() installs no new connections", async () => {
    // Regression for issue #10: close() must win against an in-flight
    // node-list refresh — a freshly dialed socket installed afterwards
    // would leak with nothing left to close it.
    const node = await startMockNode();
    const discovery = await startMockDiscovery([{ name: "5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6", address: node.address }]);
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }] });
      const before = node.connectionCount();
      await client.close();
      await (client as any).refreshNodeList();
      assert.equal(node.connectionCount(), before, "refresh after close dialed a node");
    } finally {
      await Promise.all([discovery.close(), node.close()]);
    }
  });

  it("propagates the dial error when the node is gone for good", async () => {
    const node = await startMockNode();
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
    try {
      await node.close();
      await waitFor(() => singleConnectionClosed(client), "the client to see the FIN");
      // The redial's failure is this SDK's own error, not the raw
      // system error — the same family `connect()` throws — with the
      // system error kept as `cause`.
      await assert.rejects(client.get("k"), (error: unknown) => {
        assert.ok(error instanceof ConnectionLostError, `got ${String(error)}`);
        assert.equal(error.requestWasSent, false);
        assert.match(error.message, /ECONNREFUSED/);
        assert.equal((error.cause as NodeJS.ErrnoException).code, "ECONNREFUSED");
        return true;
      });
    } finally {
      await client.close();
    }
  });

  it("a refused connect is a ConnectionLostError carrying the system error as cause", async () => {
    const port = unreachablePort();
    await assert.rejects(NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port }] }), (error: unknown) => {
      assert.ok(error instanceof ConnectionLostError, `got ${String(error)}`);
      assert.ok(error instanceof NanocachedError);
      assert.equal(error.requestWasSent, false);
      assert.match(error.message, new RegExp(`127\\.0\\.0\\.1:${port}`));
      assert.equal((error.cause as NodeJS.ErrnoException).code, "ECONNREFUSED");
      return true;
    });
  });

  it("a node at its connection limit is reported busy on the first dial", async () => {
    // A node over --max-connections answers a bare `B\n` and closes: two
    // bytes, not the three-byte identity. Seen for what it is on the
    // first probe — not retried with the lesser `A` forms the way a
    // close-before-reply door-slam is.
    let dials = 0;
    const sockets = new Set<Socket>();
    const busy = createServer((socket) => {
      dials++;
      sockets.add(socket);
      socket.on("error", () => {});
      socket.on("close", () => sockets.delete(socket));
      socket.end("B\n");
    });
    await new Promise<void>((resolve, reject) => {
      busy.once("error", reject);
      busy.listen(0, "127.0.0.1", () => resolve());
    });
    const port = (busy.address() as { port: number }).port;
    try {
      await assert.rejects(NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port }] }), (error: unknown) => {
        assert.ok(error instanceof ConnectionLostError, `got ${String(error)}`);
        assert.match(error.message, /connection limit/);
        assert.equal(error.requestWasSent, false);
        return true;
      });
      assert.equal(dials, 1);
    } finally {
      for (const socket of sockets) socket.destroy();
      await new Promise<void>((resolve) => busy.close(() => resolve()));
    }
  });

  it("cools down a failed reconnect address instead of redialing it on every call", async () => {
    const node = await startMockNode();
    const port = node.port;
    const client = await NanocachedClient.connect({
      addresses: [{ host: "127.0.0.1", port }],
      // Timing: a wide cooldown window and fast-rejection bound keep this from flaking on loaded CI runners.
      reconnectCooldownMs: 1000,
    });
    try {
      await client.set("k", "v");
      await node.close();
      await waitFor(() => singleConnectionClosed(client), "the client to see the FIN");

      // Nothing listens on `port` anymore, so this redial fails fast with
      // ECONNREFUSED and starts the cooldown window for that address.
      await assert.rejects(client.get("k"), /ECONNREFUSED/);

      // A listener now sits on the same port and answers immediately with
      // bytes the identify handshake rejects outright — deliberately not
      // the ECONNRESET/close-before-reply shape that triggers connectAndIdentify's
      // legacy-server fallback redial (identify.ts), so each dial against
      // it fails after exactly one connection, letting `connections` below
      // tell "cooldown skipped the dial" apart from "cooldown let it
      // through" unambiguously.
      const { createServer } = await import("node:net");
      let connections = 0;
      const garbageSockets = new Set<import("node:net").Socket>();
      const garbage = createServer((socket) => {
        connections++;
        garbageSockets.add(socket);
        socket.on("error", () => {});
        socket.on("close", () => garbageSockets.delete(socket));
        socket.write("XXX");
      });
      // Re-binding a just-stopped node's port can briefly fail while its
      // listener and accepted sockets finish closing: retry EADDRINUSE
      // within a short bounded deadline (node's listen already sets
      // SO_REUSEADDR on POSIX).
      const rebindDeadline = Date.now() + 5_000;
      for (;;) {
        try {
          await new Promise<void>((resolve, reject) => {
            garbage.once("error", reject);
            garbage.listen(port, "127.0.0.1", () => {
              garbage.off("error", reject);
              resolve();
            });
          });
          break;
        } catch (error) {
          if ((error as NodeJS.ErrnoException).code !== "EADDRINUSE" || Date.now() >= rebindDeadline) throw error;
          await new Promise((resolve) => setTimeout(resolve, 50));
        }
      }
      try {
        // Still within the cooldown window: rejects with the cached
        // failure near-instantly, without dialing the listener at all.
        const start = Date.now();
        await assert.rejects(client.get("k"), /ECONNREFUSED/);
        const elapsed = Date.now() - start;
        assert.ok(elapsed < 500, `expected a cooldown-fast rejection, took ${elapsed}ms`);
        assert.equal(connections, 0, "the cooldown did not prevent a redial");

        // Once the cooldown window has passed, the address is dialed
        // again, this time reaching the listener.
        await delay(1200);
        await assert.rejects(client.get("k"), /unexpected response to A/);
        assert.equal(connections, 1, "the address was never redialed after the cooldown elapsed");
      } finally {
        // The client's own socket.destroy() (identify.ts) closes its end
        // on a parse error, but doesn't guarantee the server side has
        // finished tearing down by the time this runs — close every
        // accepted socket explicitly so garbage.close()'s callback isn't
        // left waiting on one that's merely mid-teardown.
        for (const socket of garbageSockets) socket.destroy();
        await new Promise<void>((resolve) => garbage.close(() => resolve()));
      }
    } finally {
      await client.close();
    }
  });

  it("reconnects to the routed cluster member only", async () => {
    const [nodeA, nodeB] = await Promise.all([startMockNode(), startMockNode()]);
    const names = ["5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6", "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47"];
    const discovery = await startMockDiscovery([
      { name: names[0], address: nodeA.address },
      { name: names[1], address: nodeB.address },
    ]);
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }] });
      try {
        const key = "some-key";
        await client.set(key, "v");

        const ring = new HashRing(names);
        const ownerName = ring.route(Buffer.from(key));
        const owner = ownerName === names[0] ? nodeA : nodeB;
        const other = owner === nodeA ? nodeB : nodeA;

        owner.dropConnections();
        await waitFor(() => memberConnectionClosed(client, ownerName), "the client to see the FIN");

        assert.equal(await client.get(key), "v");
        assert.equal(owner.connectionCount(), 2);
        assert.equal(other.connectionCount(), 1, "reconnected a member whose connection never died");
      } finally {
        await client.close();
      }
    } finally {
      await Promise.all([discovery.close(), nodeA.close(), nodeB.close()]);
    }
  });
});

describe("NanocachedClient keep-alive", () => {
  // Keep-alive is always on with an internal interval (issue #27);
  // KEEPALIVE_TUNING exists only so these tests can shorten it.
  const defaultIntervalMs = KEEPALIVE_TUNING.intervalMs;
  afterEach(() => {
    KEEPALIVE_TUNING.intervalMs = defaultIntervalMs;
  });

  it("pings an idle connection often enough to reset the server's idle timer", async () => {
    const node = await startMockNode();
    try {
      KEEPALIVE_TUNING.intervalMs = 40;
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: node.port }],
      });
      try {
        await waitFor(() => node.getCount() >= 2, "keep-alive pings to arrive");
        // The pings rode the original connection — no reconnects happened.
        assert.equal(node.connectionCount(), 1);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("pings a connection idle for more than half an interval at the next tick (issue #1894)", async () => {
    // A tick skipped every connection idle for less than a full interval,
    // so one used just after a tick went almost two intervals — the
    // server's 60s idle limit — before its ping.
    const node = await startMockNode();
    try {
      const intervalMs = 300;
      KEEPALIVE_TUNING.intervalMs = intervalMs;
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: node.port }],
      });
      try {
        await waitFor(() => node.getCount() >= 1, "the first keep-alive ping to arrive");
        // Used just after that tick, so the next one finds it idle for
        // more than half an interval but less than a full one.
        await client.set("k", "v");
        const deadline = Date.now() + 1.5 * intervalMs;
        while (node.getCount() < 2) {
          assert.ok(Date.now() < deadline, "no keep-alive ping at the next tick");
          await delay(5);
        }
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("stops pinging once the client is closed", async () => {
    const node = await startMockNode();
    try {
      KEEPALIVE_TUNING.intervalMs = 20;
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: node.port }],
      });
      await waitFor(() => node.getCount() >= 1, "a keep-alive ping to arrive");
      await client.close();

      const pingsAtClose = node.getCount();
      await delay(100);
      assert.equal(node.getCount(), pingsAtClose);
    } finally {
      await node.close();
    }
  });

  it("does not ping a connection that real traffic keeps busy", async () => {
    const node = await startMockNode();
    try {
      KEEPALIVE_TUNING.intervalMs = 60;
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: node.port }],
      });
      try {
        for (let i = 0; i < 10; i++) {
          await client.set("k", "v");
          await delay(15);
        }
        // Every request above reset the idle clock well inside the 60ms
        // interval, so no ping should ever have fired: no `G` at all.
        assert.equal(node.getCount(), 0);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });
});

describe("NanocachedError base class (issue #44)", () => {
  it("parents every SDK error class onto one catchable family", () => {
    // Callers can catch "an expected nanocached failure" with a single
    // `instanceof NanocachedError`, like the other five SDKs' base
    // type/enum/sentinels allow.
    assert.ok(new AlreadyClosedError() instanceof NanocachedError);
    assert.ok(new WrongNodeError() instanceof NanocachedError);
    assert.ok(new ConnectionLostError("x") instanceof NanocachedError);
    assert.ok(new DecompressionError("x") instanceof NanocachedError);
    assert.ok(new DiscoveryBusyError() instanceof NanocachedError);
    // Still Errors too — existing instanceof checks keep passing.
    assert.ok(new WrongNodeError() instanceof Error);
  });

  it("classifies an auth failure as a NanocachedError", async () => {
    // Auth failure used to be a plain Error — outside any catchable
    // family.
    const node = await startMockNode({ requiredSecret: "s3cret" });
    try {
      await assert.rejects(
        NanocachedClient.connect({
          addresses: [{ host: "127.0.0.1", port: node.port }],
          authSecret: "wrong",
        }),
        (error: unknown) => error instanceof NanocachedError && /authentication failed/.test(error.message),
      );
    } finally {
      await node.close();
    }
  });
});

describe("unsolicited busy response (issue #45)", () => {
  it("poisons the connection the moment the frame arrives", async () => {
    // Regression: an unsolicited `B` (connection-limit busy) only
    // recorded lastError and kept parsing — the connection died only
    // when the server's follow-up FIN landed, and until then the client
    // could keep writing requests into it. It must be poisoned
    // immediately, like the other five SDKs.
    const { createServer, connect } = await import("node:net");
    const { Connection } = await import("../src/connection.js");

    const serverSockets: import("node:net").Socket[] = [];
    const server = createServer((socket) => {
      serverSockets.push(socket);
      // Unsolicited busy with nothing pending — and deliberately NO
      // server-side close afterwards: the client must not need the FIN.
      socket.write("B\n");
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const port = (server.address() as import("node:net").AddressInfo).port;

    try {
      const socket = connect(port, "127.0.0.1");
      await new Promise<void>((resolve) => socket.once("connect", resolve));
      const connection = new Connection(socket);

      await waitFor(() => connection.isClosed(), "the busy frame to poison the connection");
      assert.ok(socket.destroyed, "the client must destroy the socket itself");
      await assert.rejects(connection.get("k"), /connection limit reached/);
    } finally {
      for (const socket of serverSockets) socket.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });
});

describe("a forced node-list refresh and one already in flight (issue #1227)", () => {
  async function withStubbedRefresh(
    run: (ctx: { client: NanocachedClient; starts: () => number; release: (index: number) => void }) => Promise<void>,
  ): Promise<void> {
    const node = await startMockNode();
    const discovery = await startMockDiscovery([{ name: "n1", address: node.address }]);
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }] });
      try {
        const gates: Array<() => void> = [];
        // Every refresh blocks until the test releases it, so the test
        // decides which one is "in flight" when a forced caller arrives.
        (client as any).refreshNodeList = () => new Promise<void>((resolve) => gates.push(resolve));
        await run({ client, starts: () => gates.length, release: (index) => gates[index]() });
      } finally {
        await client.close();
      }
    } finally {
      await Promise.all([discovery.close(), node.close()]);
    }
  }

  it("is not satisfied by a refresh that started before the failure; callers share one follow-up", async () => {
    await withStubbedRefresh(async ({ client, starts, release }) => {
      const refresh = (force: boolean) => (client as any).maybeRefreshNodeList({ force }) as Promise<void>;
      // An ordinary staleness refresh starts first and stays in flight: it
      // fetched its list before the failures below.
      (client as any).lastNodeListFetch = Number.NEGATIVE_INFINITY;
      let staleDone = false;
      const stale = refresh(false).then(() => (staleDone = true));
      assert.equal(starts(), 1);

      let forcedDone = 0;
      const forced = [refresh(true), refresh(true), refresh(true)].map((p) => p.then(() => forcedDone++));
      await delay(20);
      assert.equal(forcedDone, 0);

      release(0);
      await stale;
      await waitFor(() => starts() === 2, "a refresh that starts after the failure");
      await delay(20);
      assert.equal(starts(), 2, "the three forced callers must share one follow-up refresh");
      assert.equal(forcedDone, 0, "the old refresh must not satisfy a forced caller");

      release(1);
      await Promise.all(forced);
      assert.equal(forcedDone, 3);
      assert.ok(staleDone);
      assert.equal(starts(), 2);
    });
  });

  it("an ordinary caller still joins whichever refresh is in flight", async () => {
    await withStubbedRefresh(async ({ client, starts, release }) => {
      const refresh = (force: boolean) => (client as any).maybeRefreshNodeList({ force }) as Promise<void>;
      (client as any).lastNodeListFetch = Number.NEGATIVE_INFINITY;
      const first = refresh(false);
      const second = refresh(false);
      assert.equal(starts(), 1);
      release(0);
      await Promise.all([first, second]);
      assert.equal(starts(), 1);
    });
  });
});

describe("the reconnect cooldown map follows the roster (issue #1547)", () => {
  it("a refresh drops a cooldown for an address that is no longer listed, whenever the entry was written", async () => {
    const node = await startMockNode();
    const discovery = await startMockDiscovery([{ name: "n1", address: node.address }]);
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }] });
      try {
        const cooldowns = (client as any).reconnectCooldowns as Map<string, { until: number; error: Error }>;
        // What a redial that loses the race with a refresh leaves behind: its
        // member was removed (and its cleanup run) before it failed, so it
        // writes the cooldown for an address no roster lists any more.
        const departed = "127.0.0.1:9";
        cooldowns.set(departed, { until: performance.now() + 60_000, error: new Error("connect timed out") });
        cooldowns.set(node.address, { until: performance.now() + 60_000, error: new Error("still listed") });

        await (client as any).maybeRefreshNodeList({ force: true });

        assert.equal(cooldowns.has(departed), false, "the departed address's cooldown must be pruned");
        assert.equal(cooldowns.has(node.address), true, "a listed address keeps its cooldown");
      } finally {
        await client.close();
      }
    } finally {
      await Promise.all([discovery.close(), node.close()]);
    }
  });
});

describe("forced node-list refreshes are rate-limited (issue #1530)", () => {
  // Two nodes at R=1 with node A dead and still listed by discovery (its
  // liveness window): every operation whose primary is A fails and forces a
  // refresh that installs the same list.
  async function withDeadPrimary(
    run: (ctx: { client: NanocachedClient; discovery: MockDiscovery; deadKey: string }) => Promise<void>,
  ): Promise<void> {
    const names = ["5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6", "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47"];
    const [dead, live] = await Promise.all([startMockNode(), startMockNode()]);
    const discovery = await startMockDiscovery([
      { name: names[0], address: dead.address },
      { name: names[1], address: live.address },
    ]);
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }] });
    try {
      const ring = new HashRing(names);
      let deadKey = "";
      for (let i = 0; deadKey === ""; i++) if (ring.owners(Buffer.from(`k${i}`), 1)[0] === names[0]) deadKey = `k${i}`;
      await dead.close();
      await waitFor(() => memberConnectionClosed(client, names[0]), "the client to see the FIN");
      await run({ client, discovery, deadKey });
    } finally {
      await client.close();
      await Promise.all([discovery.close(), live.close(), dead.close().catch(() => {})]);
    }
  }

  it("a caller failing against a dead primary over and over does not open a discovery connection per failure", async () => {
    await withDeadPrimary(async ({ client, discovery, deadKey }) => {
      const before = discovery.listCount();
      for (let i = 0; i < 40; i++) await assert.rejects(client.set(deadKey, "v"));
      // One refresh for the first failure; the rest fall inside the window.
      assert.ok(discovery.listCount() - before <= 2, `discovery saw ${discovery.listCount() - before} node-list fetches`);
    });
  });

  it("refreshes again once the window has passed", async () => {
    await withDeadPrimary(async ({ client, discovery, deadKey }) => {
      await assert.rejects(client.set(deadKey, "v"));
      const afterFirst = discovery.listCount();
      await delay(300);
      await assert.rejects(client.set(deadKey, "v"));
      assert.equal(discovery.listCount(), afterFirst + 1);
    });
  });

  it("concurrent failures share the refreshes instead of each starting one", async () => {
    await withDeadPrimary(async ({ client, discovery, deadKey }) => {
      const before = discovery.listCount();
      await Promise.all(Array.from({ length: 40 }, () => assert.rejects(client.set(deadKey, "v"))));
      assert.ok(discovery.listCount() - before <= 2, `discovery saw ${discovery.listCount() - before} node-list fetches`);
    });
  });
});

describe("a redial finishing after close() (issue #1216)", () => {
  // close() only closes the connections installed when it runs, so a redial
  // that resolves after close() must not install its result. The race is a
  // few microtasks wide; `ensureConnected` is wrapped so close() runs
  // exactly there, right after the redial resolves.
  async function closeRightAfterRedial(mode: "single" | "cluster" | "proxy"): Promise<void> {
    const node = await startMockNode();
    const discovery =
      mode === "single" ? null : await startMockDiscovery(mode === "cluster" ? [{ name: "n1", address: node.address }] : []);
    if (discovery !== null && mode === "proxy") discovery.setProxies([{ name: "p1", address: node.address }]);
    let redialed: Connection | null = null;
    try {
      const client = await NanocachedClient.connect(
        mode === "single"
          ? { addresses: [{ host: "127.0.0.1", port: node.port }] }
          : { addresses: [{ host: "127.0.0.1", port: discovery!.port }], viaProxy: mode === "proxy" },
      );
      const current = (): Connection => {
        const target = (client as any).target;
        return target.kind === "cluster" ? target.members.get("n1").connection : target.connection;
      };
      try {
        await client.set("k", "v");
        const dead = current();
        node.dropConnections();
        await waitFor(() => dead.isClosed(), "the connection to be dropped");

        const original = (client as any).ensureConnected.bind(client);
        (client as any).ensureConnected = async (...args: unknown[]) => {
          redialed = await original(...args);
          void client.close();
          return redialed;
        };

        await assert.rejects(client.get("k"), AlreadyClosedError);
        assert.ok(redialed !== null, "the get must have redialed");
        await waitFor(() => (redialed as unknown as Connection).isClosed(), "the redialed connection to be closed");
      } finally {
        (redialed as Connection | null)?.close();
        if (!client.isClosed()) await client.close();
      }
    } finally {
      await Promise.all([discovery?.close(), node.close()]);
    }
  }

  it("a single-node client closes the redialed connection", () => closeRightAfterRedial("single"));
  it("a cluster client closes the redialed connection", () => closeRightAfterRedial("cluster"));
  it("a proxy-mode client closes the redialed connection", () => closeRightAfterRedial("proxy"));
});

describe("a node-list refresh that is still dialing new nodes (issue #1615)", () => {
  const nameA = "5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6";
  const nameB = "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47";
  const nameC = "c3b2a190-8d7e-4f6a-9b5c-4d3e2f1a0b9c";

  // The departed node B is still in the client's ring while the refresh
  // waits for the dial of the new node C, which accepts the socket and never
  // answers until the test lets go of it. An operation that is routed to B
  // in that window must not leave a connection to B open on a member the
  // refresh then drops.
  for (const alreadyDead of [false, true]) {
    it(`leaves no connection to a departed node open (its connection ${alreadyDead ? "was already dead" : "was alive"} when the refresh began)`, async () => {
      const [nodeA, nodeB] = await Promise.all([startMockNode(), startMockNode()]);
      const heldSockets: Socket[] = [];
      // A node that closes on the extended handshake is retried with the
      // plain one, so once let go the held address refuses every dial.
      let released = false;
      const held = createServer((socket) => {
        heldSockets.push(socket);
        socket.on("error", () => {});
        if (released) socket.destroy();
      });
      await new Promise<void>((resolve) => held.listen(0, "127.0.0.1", resolve));
      const heldAddress = `127.0.0.1:${(held.address() as import("node:net").AddressInfo).port}`;
      const discovery = await startMockDiscovery([
        { name: nameA, address: nodeA.address },
        { name: nameB, address: nodeB.address },
      ]);
      try {
        const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }] });
        try {
          const departed = (client as any).target.members.get(nameB) as { connection: Connection | null };
          const original = departed.connection as Connection;
          if (alreadyDead) {
            nodeB.dropConnections();
            await waitFor(() => original.isClosed(), "the connection to be dropped");
          }

          discovery.setNodes([
            { name: nameA, address: nodeA.address },
            { name: nameC, address: heldAddress },
          ]);
          const refresh = (client as any).refreshNodeList() as Promise<void>;
          await waitFor(() => heldSockets.length > 0, "the refresh to start dialing the new node");

          let key = "";
          for (let i = 0; key === ""; i++) {
            if (new HashRing([nameA, nameB]).owners(Buffer.from(`departed-${i}`), 1)[0] === nameB) key = `departed-${i}`;
          }
          await Promise.race([
            client.set(key, "v"),
            delay(5_000).then(() => {
              throw new Error("the operation routed to the departed node did not finish");
            }),
          ]);

          released = true;
          for (const socket of heldSockets) socket.destroy();
          await refresh;
          assert.equal((client as any).target.members.has(nameB), false, "the refresh must have dropped the departed node");

          // Nothing references the departed member any more, so nothing
          // would ever close a connection left on it.
          await waitFor(() => original.isClosed(), "the departed node's original connection to close");
          await waitFor(
            () => departed.connection === null || departed.connection.isClosed(),
            "the connection on the departed member to close (a connection left there is never closed again)",
          );
        } finally {
          await client.close();
        }
      } finally {
        for (const socket of heldSockets) socket.destroy();
        await Promise.all([
          nodeA.close(),
          nodeB.close(),
          discovery.close(),
          new Promise<void>((resolve) => held.close(() => resolve())),
        ]);
      }
    });
  }
});

describe("a request that needs a redial after close() does not dial (issue #1613)", () => {
  // An operation that was already running when close() destroyed its
  // connection reaches the redial path with the client closed. It must fail
  // as closed before opening a socket, not spend a connect deadline dialing
  // (and then close what it dialed).
  async function redialAfterClose(mode: "single" | "cluster" | "proxy"): Promise<void> {
    const node = await startMockNode();
    const discovery =
      mode === "single" ? null : await startMockDiscovery(mode === "cluster" ? [{ name: "n1", address: node.address }] : []);
    if (discovery !== null && mode === "proxy") discovery.setProxies([{ name: "p1", address: node.address }]);
    try {
      const client = await NanocachedClient.connect(
        mode === "single"
          ? { addresses: [{ host: "127.0.0.1", port: node.port }] }
          : { addresses: [{ host: "127.0.0.1", port: discovery!.port }], viaProxy: mode === "proxy" },
      );
      await client.close();
      const connectionsBefore = node.connectionCount();
      const redial =
        mode === "single"
          ? () => (client as any).singleConnection()
          : mode === "proxy"
            ? () => (client as any).proxyConnection()
            : () => (client as any).memberConnection("n1");
      await assert.rejects(redial(), AlreadyClosedError);
      assert.equal(node.connectionCount(), connectionsBefore, "no connection may be opened for a closed client");
    } finally {
      await Promise.all([discovery?.close(), node.close()]);
    }
  }

  it("a single-node client fails as closed without dialing", () => redialAfterClose("single"));
  it("a cluster client fails as closed without dialing", () => redialAfterClose("cluster"));
  it("a proxy-mode client fails as closed without dialing", () => redialAfterClose("proxy"));
});

describe("unsolicited response with nothing pending (issue #1177)", () => {
  it("poisons the connection instead of silently dropping the reply", async () => {
    // Regression: a parsed response with no pending request was discarded
    // (`if (waiter === undefined) continue`) and the connection stayed
    // open, where the Python and Go SDKs poison it. The server here sends
    // a stored-ack nobody asked for, and never closes its side.
    const { createServer, connect } = await import("node:net");
    const { Connection } = await import("../src/connection.js");

    const serverSockets: import("node:net").Socket[] = [];
    const server = createServer((socket) => {
      serverSockets.push(socket);
      socket.write("S\n");
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const port = (server.address() as import("node:net").AddressInfo).port;

    try {
      const socket = connect(port, "127.0.0.1");
      await new Promise<void>((resolve) => socket.once("connect", resolve));
      const connection = new Connection(socket);

      await waitFor(() => connection.isClosed(), "the unsolicited reply to poison the connection");
      assert.ok(socket.destroyed, "the client must destroy the socket itself");
      await assert.rejects(connection.get("k"), (error: unknown) => {
        assert.ok(error instanceof ConnectionLostError);
        assert.match((error as Error).message, /unsolicited .* response .*desynced/);
        return true;
      });
    } finally {
      for (const socket of serverSockets) socket.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });
});

describe("Connection.close() marks the connection closed synchronously (issue #1614)", () => {
  async function withServer(run: (port: number, received: () => number) => Promise<void>): Promise<void> {
    const serverSockets: Socket[] = [];
    let bytes = 0;
    const server = createServer((socket) => {
      serverSockets.push(socket);
      socket.on("data", (chunk) => {
        bytes += chunk.length;
      });
      socket.on("error", () => {});
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    try {
      await run((server.address() as import("node:net").AddressInfo).port, () => bytes);
    } finally {
      for (const socket of serverSockets) socket.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  }

  async function open(port: number): Promise<Connection> {
    const { connect } = await import("node:net");
    const socket = connect(port, "127.0.0.1");
    await new Promise<void>((resolve) => socket.once("connect", resolve));
    return new Connection(socket);
  }

  it("a request issued in the same tick is rejected as never sent", async () => {
    await withServer(async (port, received) => {
      const connection = await open(port);
      connection.close();
      assert.equal(connection.isClosed(), true);
      await assert.rejects(connection.get("k"), (error: unknown) => {
        assert.ok(error instanceof ConnectionLostError);
        assert.equal(error.requestWasSent, false);
        return true;
      });
      await delay(20);
      assert.equal(received(), 0, "nothing may reach the server");
    });
  });

  it("a request already written when close() runs is still reported as sent", async () => {
    await withServer(async (port, received) => {
      const connection = await open(port);
      const pending = connection.get("k");
      pending.catch(() => {});
      await waitFor(() => received() > 0, "the request to reach the server");
      connection.close();
      await assert.rejects(pending, (error: unknown) => {
        assert.ok(error instanceof ConnectionLostError);
        assert.equal(error.requestWasSent, true);
        return true;
      });
    });
  });
});

describe("onData's fatal paths route through poison() (issue #187)", () => {
  it("a malformed response marks the connection closed synchronously, before the 'close' event", async () => {
    // Regression: onData's response-parse-failure branch called
    // socket.destroy() directly instead of poison(), so `closed` stayed
    // false until destroy()'s 'close' event landed on a later tick —
    // long enough for another request to pick this already-dead
    // connection and write into it (extra ConnectionLostError + retry).
    const { createServer, connect } = await import("node:net");
    const { Connection } = await import("../src/connection.js");

    const serverSockets: import("node:net").Socket[] = [];
    const server = createServer((socket) => {
      serverSockets.push(socket);
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const port = (server.address() as import("node:net").AddressInfo).port;

    try {
      const socket = connect(port, "127.0.0.1");
      await new Promise<void>((resolve) => socket.once("connect", resolve));
      const connection = new Connection(socket);
      const request = connection.get("k");

      // Registered after Connection's own constructor already attached
      // its 'data' listener, so Node invokes this one second for the
      // same event — strictly after onData (and the poison() it must
      // now trigger) has run, but still in the same synchronous turn as
      // the data delivery, well before 'close' gets any chance to fire.
      let closedWithinDataEvent = false;
      socket.on("data", () => {
        closedWithinDataEvent = connection.isClosed();
      });

      await waitFor(() => serverSockets.length === 1, "the server to accept the connection");
      // Three fields where an untagged `V` response has one, or two when it
      // answers a get-and-touch with the TTL now in effect (issue #825) —
      // a garbage header that desyncs the stream.
      serverSockets[0].write("V 5 5 5\n");

      await assert.rejects(request, /invalid value header/);
      assert.equal(closedWithinDataEvent, true, "isClosed() must already be true within the same 'data' event turn");
      assert.equal(connection.isClosed(), true);
    } finally {
      for (const s of serverSockets) s.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it("an oversized ttl field marks the connection closed synchronously (issue #233)", async () => {
    // Regression, updated for issue #233: this used to be a giant,
    // still-incomplete `I` frame reaching onData's oversize-frame
    // backstop (the one covering a value body that never assembles into
    // a parseable frame, issue #12 follow-up) — parseTtlSeconds' TTL
    // field was, at the time, the *only* per-field header check without
    // a digit-count cap of its own (unlike the tag field), so it was the
    // one way to grow a single already-assembled buffer straight past
    // MAX_RESPONSE_FRAME_LENGTH. Issue #233 closed that gap: every
    // per-field check now has a bound at least as tight as the frame as
    // a whole, so this exact byte sequence no longer reaches the
    // backstop at all — it fails parseTtlSeconds' own bound instead,
    // taking onData's *other* fatal path (the parse-failure branch the
    // sibling test above already covers generally). Kept here, re-aimed
    // at that branch, specifically for this byte sequence: still the
    // same synchronous-isClosed()-before-'close' guarantee that matters,
    // still poison() rather than a direct destroy().
    const { createServer, connect } = await import("node:net");
    const { Connection } = await import("../src/connection.js");

    const serverSockets: import("node:net").Socket[] = [];
    const server = createServer((socket) => {
      serverSockets.push(socket);
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const port = (server.address() as import("node:net").AddressInfo).port;

    try {
      const socket = connect(port, "127.0.0.1");
      await new Promise<void>((resolve) => socket.once("connect", resolve));
      const connection = new Connection(socket);
      const request = connection.get("k");

      // An untagged `I <len> <ttl>` header whose TTL digit string alone
      // is already well past Number.MAX_SAFE_INTEGER's digit count —
      // exactly the shape that used to grow the buffer unchecked.
      const oversizeTtl = "9".repeat(64);
      const frame = Buffer.from(`I 5 ${oversizeTtl}\n`, "ascii");

      (connection as unknown as { onData(chunk: Buffer): void }).onData(frame);

      // True immediately after the synchronous onData() call returns —
      // no 'close' event has had any chance to fire yet.
      assert.equal(connection.isClosed(), true, "isClosed() must flip synchronously within the onData() call itself");
      await assert.rejects(request, /invalid ttl in response/);
    } finally {
      for (const s of serverSockets) s.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });
});

describe("a failed write poisons the connection (audit finding)", () => {
  it("marks the connection closed and rejects other in-flight requests promptly, not after the 30s timeout", async () => {
    // Regression: Connection.send()'s write callback only spliced the
    // failing waiter out of `pending` and rejected it — unlike
    // mismatch(), the request-timer handler, and onData's tag-mismatch
    // path (and unlike the Python SDK's _connection.py, which _poison()s
    // on any write OSError), it never marked the connection closed or
    // destroyed the socket. Every other in-flight request was left
    // pending, with nothing left to notice the socket was dead until the
    // 30s request timeout eventually fired.
    const { createServer, connect } = await import("node:net");
    const { Connection } = await import("../src/connection.js");

    const serverSockets: import("node:net").Socket[] = [];
    const server = createServer((socket) => {
      serverSockets.push(socket);
      // Never reply — the point is to prove a *write* failure alone
      // poisons the connection, independent of anything the server does.
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const port = (server.address() as import("node:net").AddressInfo).port;

    try {
      const socket = connect(port, "127.0.0.1");
      await new Promise<void>((resolve) => socket.once("connect", resolve));
      const connection = new Connection(socket);

      // Sent while the socket is still healthy, so its write succeeds
      // and it's left genuinely pending — proving it gets swept up by
      // the poison triggered below, not just failing on its own write.
      const secondRequest = connection.get("second");

      // Stub the next write to fail, the way a dead peer (EPIPE,
      // ECONNRESET) would, without actually breaking the socket —
      // deterministic, and doesn't depend on OS-level timing.
      const writeMock = mock.method(socket, "write", ((_data: unknown, cb?: (error?: Error) => void) => {
        if (typeof cb === "function") cb(Object.assign(new Error("write EPIPE"), { code: "EPIPE" }));
        return true;
      }) as typeof socket.write);

      try {
        const started = Date.now();
        await assert.rejects(connection.get("first"), /connection failed/);
        assert.equal(connection.isClosed(), true);
        assert.ok(socket.destroyed, "the client must destroy the socket itself");
        await assert.rejects(secondRequest, /connection failed/);
        assert.ok(Date.now() - started < 2_000, "other in-flight requests must not wait for the 30s request timeout");
      } finally {
        writeMock.mock.restore();
      }
    } finally {
      for (const socket of serverSockets) socket.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });
});

describe("NanocachedClient request timeout (issue #42)", () => {
  // REQUEST_TIMEOUT_TUNING exists only so these tests can shorten it.
  const defaultTimeoutMs = REQUEST_TIMEOUT_TUNING.timeoutMs;
  afterEach(() => {
    REQUEST_TIMEOUT_TUNING.timeoutMs = defaultTimeoutMs;
  });

  it("fails a request to a half-open server within the timeout instead of hanging", async () => {
    // Regression: a server that completes the A handshake but then never
    // answers a G/S/D used to hang get/set/delete forever — there was no
    // in-flight request timeout at all.
    const node = await startMockNode();
    try {
      REQUEST_TIMEOUT_TUNING.timeoutMs = 150;
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: node.port }],
      });
      try {
        await client.set("k", "v");
        node.goSilentAfterHandshake();

        const started = Date.now();
        // In cluster mode the client's retry layer redials once after the
        // first timeout (see the tests below); single mode does not.
        await assert.rejects(
          client.get("k"),
          (error: unknown) => error instanceof Error && /request timed out/.test(error.message),
        );
        assert.ok(Date.now() - started < 2_000, "get() should fail well under 2s");
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("in proxy mode a request that hit the request timeout is not redialed and resent", async () => {
    // Go, Rust, Java and .NET do not resend a proxy-mode request after its
    // own timeout: the same hung proxy would stall the resend for another
    // full window.
    const proxy = await startMockNode();
    const discovery = await startMockDiscovery([]);
    discovery.setProxies([{ name: "proxy-1", address: proxy.address }]);
    try {
      REQUEST_TIMEOUT_TUNING.timeoutMs = 200;
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: discovery.port }],
        viaProxy: true,
      });
      try {
        await client.set("k", "v");
        proxy.goSilentAfterHandshake();
        const connectionsBefore = proxy.connectionCount();

        const started = Date.now();
        await assert.rejects(
          client.get("k"),
          (error: unknown) => error instanceof Error && /request timed out/.test(error.message),
        );
        const elapsed = Date.now() - started;
        assert.ok(elapsed < 350, `get() took ${elapsed}ms: it was resent after the timeout`);
        assert.equal(proxy.connectionCount(), connectionsBefore, "no redial after a request timeout");
      } finally {
        await client.close();
      }
    } finally {
      await Promise.all([discovery.close(), proxy.close()]);
    }
  });

  it("in cluster mode a request that hit the request timeout is retried once after a refresh", async () => {
    // As Go's withClusterRetry, Java's withWrongNodeRetry and .NET's
    // WithClusterRetryAsync: the cluster-level retry re-resolves the owners
    // after a forced refresh, so a timed-out request gets exactly one more
    // attempt (here on a new connection to the same silent node).
    const node = await startMockNode();
    const discovery = await startMockDiscovery([{ name: "5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6", address: node.address }]);
    try {
      REQUEST_TIMEOUT_TUNING.timeoutMs = 200;
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: discovery.port }],
      });
      try {
        await client.set("k", "v");
        node.goSilentAfterHandshake();
        const connectionsBefore = node.connectionCount();
        const listsBefore = discovery.listCount();

        await assert.rejects(
          client.get("k"),
          (error: unknown) => error instanceof Error && /request timed out/.test(error.message),
        );
        assert.equal(node.connectionCount(), connectionsBefore + 1, "one retry on a new connection");
        assert.ok(discovery.listCount() > listsBefore, "the retry follows a forced refresh");
      } finally {
        await client.close();
      }
    } finally {
      await Promise.all([discovery.close(), node.close()]);
    }
  });

  it("steady new requests do not postpone half-open detection", async () => {
    // The deadline is progress-based: new sends must not extend it while
    // an older request is still waiting (mirrors the Go SDK's regression
    // test of the same name).
    const node = await startMockNode();
    try {
      REQUEST_TIMEOUT_TUNING.timeoutMs = 200;
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: node.port }],
      });
      try {
        await client.set("k", "v");
        node.goSilentAfterHandshake();

        // New requests keep arriving well inside every deadline window
        // (once the connection is poisoned they just fail fast).
        const ticker = setInterval(() => {
          client.get("more").catch(() => {});
        }, 50);
        try {
          const started = Date.now();
          await assert.rejects(
            client.get("k"),
            (error: unknown) => error instanceof Error && /request timed out/.test(error.message),
          );
          assert.ok(Date.now() - started < 2_000, "get() should fail well under 2s");
        } finally {
          clearInterval(ticker);
        }
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });
});

describe("NanocachedClient incr/decr against a single node (issue #129)", () => {
  it("returns null on a missing key", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        assert.equal(await client.incr("missing"), null);
        assert.equal(await client.decr("missing"), null);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("throws NotNumericError when the stored value isn't INCR's counter grammar", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.set("greeting", "hello");
        await assert.rejects(client.incr("greeting"), NotNumericError);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("increments an existing counter and returns the new value", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.set("counter", "10");
        assert.equal(await client.incr("counter"), 11);
        assert.equal(await client.incr("counter", 5), 16);
        assert.equal(await client.get("counter"), "16");
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("decr with a positive amount is the same result as incr with the negated delta", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.set("a", "100");
        await client.set("b", "100");
        assert.equal(await client.decr("a", 7), await client.incr("b", -7));
        assert.equal(await client.get("a"), await client.get("b"));
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("negative deltas can drive the counter negative", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.set("counter", "3");
        assert.equal(await client.incr("counter", -10), -7);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("works scoped to a namespace, same as get/set/delete", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        const ns = client.namespace("counters");
        await ns.set("hits", "1");
        assert.equal(await ns.incr("hits"), 2);
        assert.equal(await client.incr("hits"), null); // default namespace is untouched
        assert.equal(node.namespacedStore("counters").get("hits")?.toString("ascii"), "2");
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("returns a number right up to Number.MAX_SAFE_INTEGER, then rejects with CounterOutOfRangeError past it (issue #224)", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.set("counter", String(Number.MAX_SAFE_INTEGER - 1));
        assert.equal(await client.incr("counter"), Number.MAX_SAFE_INTEGER);

        // One past MAX_SAFE_INTEGER (2^53, still exactly representable as
        // a double but not a "safe" integer) must reject rather than
        // silently hand back a value that isn't necessarily what the
        // server actually stored.
        await assert.rejects(client.incr("counter"), CounterOutOfRangeError);
        // The increment itself still happened — the throw only refuses to
        // report the value back to this call.
        assert.equal(node.store.get("counter")?.toString("ascii"), String(Number.MAX_SAFE_INTEGER + 1));
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("rejects with CounterOutOfRangeError at 2^53+1 without rounding the stored value", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        const twoToThe53 = 2n ** 53n;
        await client.set("counter", twoToThe53.toString());
        await assert.rejects(client.incr("counter"), CounterOutOfRangeError);
        // The exact digits the server stored (2^53 + 1) must be intact —
        // not `String(Number("...53"))`, which would round back down to
        // 2^53 (JS's ties-to-even rule on the first unsafe integer).
        assert.equal(node.store.get("counter")?.toString("ascii"), (twoToThe53 + 1n).toString());
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });
});

describe("NanocachedClient incr/decr checks closed before compression (issue #413)", () => {
  it("throws AlreadyClosedError, not CompressionIncompatibleError, from incr/decr after close() on a compress-enabled client", async () => {
    // Regression: incrInNamespace used to check `this.compress` before
    // `this.closed`, unlike every other public method on this client
    // (get/set/delete/cas/clear all check closed first) — so
    // close()+incr() on a compress-enabled client surfaced the wrong
    // error type.
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: node.port }],
        compress: true,
      });
      await client.close();
      await assert.rejects(client.incr("counter"), AlreadyClosedError);
      await assert.rejects(client.decr("counter"), AlreadyClosedError);
    } finally {
      await node.close();
    }
  });
});

describe("NanocachedClient incr/decr rejects on a compress-enabled client (issue #321)", () => {
  it("throws CompressionIncompatibleError from incr/decr before any I/O", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: node.port }],
        compress: true,
      });
      try {
        await assert.rejects(client.incr("counter"), CompressionIncompatibleError);
        await assert.rejects(client.decr("counter"), CompressionIncompatibleError);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("throws CompressionIncompatibleError from a namespace handle's incr/decr too", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: node.port }],
        compress: true,
      });
      try {
        const ns = client.namespace("ns");
        await assert.rejects(ns.incr("counter"), CompressionIncompatibleError);
        await assert.rejects(ns.decr("counter"), CompressionIncompatibleError);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });
});

describe("NanocachedClient compare-and-set against a single node (issue #141)", () => {
  it("putIfAbsent stores and returns true when the key is missing", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        assert.equal(await client.putIfAbsent("k", "v1"), true);
        assert.equal(await client.get("k"), "v1");
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("putIfAbsent returns false and leaves the value untouched when the key already exists", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.set("k", "original");
        assert.equal(await client.putIfAbsent("k", "v2"), false);
        assert.equal(await client.get("k"), "original");
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("replaceIfPresent replaces and returns true when the key exists, regardless of its value", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.set("k", "original");
        assert.equal(await client.replaceIfPresent("k", "updated"), true);
        assert.equal(await client.get("k"), "updated");
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("replaceIfPresent returns false and stores nothing when the key is missing", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        assert.equal(await client.replaceIfPresent("missing", "v"), false);
        assert.equal(await client.get("missing"), null);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("replace succeeds when the token matches the current stored bytes, and fails when it doesn't", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.set("k", "v1");
        const token = contentDigest(Buffer.from("v1", "utf8"));

        // Stale token (value changed underneath since the digest was taken).
        await client.set("k", "v-changed");
        assert.equal(await client.replace("k", token, "v2"), false);
        assert.equal(await client.get("k"), "v-changed");

        // Fresh token from an actual read.
        const fresh = await client.getWithToken("k");
        assert.ok(fresh !== null);
        assert.equal(await client.replace("k", fresh.token, "v2"), true);
        assert.equal(await client.get("k"), "v2");
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("replace fails against a missing key", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        const token = contentDigest(Buffer.from("anything", "utf8"));
        assert.equal(await client.replace("missing", token, "v"), false);
        assert.equal(await client.get("missing"), null);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("deleteIfMatches deletes and returns true when the token matches", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.set("k", "v1");
        const { token } = (await client.getWithToken("k"))!;
        assert.equal(await client.deleteIfMatches("k", token), true);
        assert.equal(await client.get("k"), null);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("deleteIfMatches returns false on a stale token or a missing key, without deleting", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.set("k", "v1");
        const staleToken = contentDigest(Buffer.from("not the stored value", "utf8"));
        assert.equal(await client.deleteIfMatches("k", staleToken), false);
        assert.equal(await client.get("k"), "v1");

        const missingToken = contentDigest(Buffer.from("anything", "utf8"));
        assert.equal(await client.deleteIfMatches("missing", missingToken), false);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("getWithToken returns null on a miss, matching get's own convention", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        assert.equal(await client.getWithToken("missing"), null);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("getWithToken's token equals contentDigest of the raw stored bytes", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.set("k", "hello world");
        const result = await client.getWithToken("k");
        assert.ok(result !== null);
        assert.deepEqual(result.value, Buffer.from("hello world", "utf8"));
        assert.equal(result.token, contentDigest(Buffer.from("hello world", "utf8")));
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("works scoped to a namespace, same as get/set/delete/incr", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        const ns = client.namespace("things");
        assert.equal(await ns.putIfAbsent("k", "v1"), true);
        assert.equal(await client.get("k"), null); // default namespace untouched
        assert.equal(node.namespacedStore("things").get("k")?.toString("utf8"), "v1");

        const { token } = (await ns.getWithToken("k"))!;
        assert.equal(await ns.replace("k", token, "v2"), true);
        assert.equal(await ns.deleteIfMatches("k", contentDigest(Buffer.from("v2", "utf8"))), true);
        assert.equal(await ns.getBytes("k"), null);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("applies the TTL given to putIfAbsent/replaceIfPresent/replace", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.putIfAbsent("k", "v1", 120);
        assert.equal(node.lastSetTtl(), 120);

        await client.replaceIfPresent("k", "v2", 60);
        assert.equal(node.lastSetTtl(), 60);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });
});

describe("NanocachedClient replication (client-side replication, R=2)", () => {
  const names = ["5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6", "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47"];

  async function startReplicatedCluster() {
    const [nodeA, nodeB] = await Promise.all([startMockNode(), startMockNode()]);
    const nodes = [
      { name: names[0], mock: nodeA },
      { name: names[1], mock: nodeB },
    ];
    const discovery = await startMockDiscovery(
      nodes.map(({ name, mock }) => ({ name, address: mock.address })),
      { replication: 2 },
    );

    return {
      nodes,
      discovery,
      ownerOf(key: string) {
        const ring = new HashRing(names);
        const [primary, replica] = ring.owners(Buffer.from(key), 2);
        return {
          primary: nodes.find(({ name }) => name === primary)!,
          replica: nodes.find(({ name }) => name === replica)!,
        };
      },
      close: async () => {
        await Promise.all([discovery.close(), nodeA.close(), nodeB.close()]);
      },
    };
  }

  it("learns R from discovery and fans writes out to every owner", async () => {
    const cluster = await startReplicatedCluster();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
      try {
        assert.equal(client.replication, 2);

        const keys = Array.from({ length: 20 }, (_, i) => `key-${i}`);
        await Promise.all(keys.map((key) => client.set(key, `value of ${key}`)));

        // With R=2 over 2 nodes, every key must be on BOTH nodes.
        for (const key of keys) {
          for (const { name, mock } of cluster.nodes) {
            assert.ok(mock.store.has(key), `${key} is missing from ${name}`);
          }
        }
      } finally {
        await client.close();
      }
    } finally {
      await cluster.close();
    }
  });

  it("serves reads from the replica when the primary node dies", async () => {
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
    try {
      const key = "survives-a-node-death";
      await client.set(key, "still here");

      const { primary } = cluster.ownerOf(key);
      // Kill the primary outright — server gone, not just the connection.
      await primary.mock.close();
      await waitFor(() => memberConnectionClosed(client, primary.name), "the client to see the FIN");

      assert.equal(await client.get(key), "still here");
    } finally {
      await client.close();
      await cluster.close().catch(() => {});
    }
  });

  it("does not fail a write when a replica is down", async () => {
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
    try {
      const key = "written-despite-dead-replica";
      const { primary, replica } = cluster.ownerOf(key);

      await replica.mock.close();
      await waitFor(() => memberConnectionClosed(client, replica.name), "the client to see the FIN");

      await client.set(key, "v");
      assert.ok(primary.mock.store.has(key));
      assert.equal(await client.get(key), "v");
    } finally {
      await client.close();
      await cluster.close().catch(() => {});
    }
  });

  it("routes writes around a dead primary once discovery drops it", async () => {
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
    try {
      const key = "written-after-primary-death";
      const { primary, replica } = cluster.ownerOf(key);

      // The primary dies AND discovery has already noticed: the first
      // write attempt fails on the dead primary, forcing a refresh that
      // re-ranks onto the survivor, and the retry succeeds.
      await primary.mock.close();
      cluster.discovery.setNodes([{ name: replica.name, address: replica.mock.address }]);
      await waitFor(() => memberConnectionClosed(client, primary.name), "the client to see the FIN");

      await client.set(key, "v");
      assert.equal(await client.get(key), "v");
      assert.ok(replica.mock.store.has(key));
    } finally {
      await client.close();
      await cluster.close().catch(() => {});
    }
  });

  it("fans deletes out to every owner", async () => {
    const cluster = await startReplicatedCluster();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
      try {
        const key = "deleted-everywhere";
        await client.set(key, "v");
        for (const { mock } of cluster.nodes) assert.ok(mock.store.has(key));

        assert.equal(await client.delete(key), true);
        for (const { name, mock } of cluster.nodes) {
          assert.ok(!mock.store.has(key), `${key} still present on ${name}`);
        }
      } finally {
        await client.close();
      }
    } finally {
      await cluster.close();
    }
  });

  it("reports replication 1 against a single node", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        assert.equal(client.replication, 1);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });
});

describe("NanocachedClient incr/decr cluster replication (issue #129) — primary computes, replicas get the result via set", () => {
  const names = ["5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6", "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47"];

  async function startReplicatedCluster() {
    const [nodeA, nodeB] = await Promise.all([startMockNode(), startMockNode()]);
    const nodes = [
      { name: names[0], mock: nodeA },
      { name: names[1], mock: nodeB },
    ];
    const discovery = await startMockDiscovery(
      nodes.map(({ name, mock }) => ({ name, address: mock.address })),
      { replication: 2 },
    );

    return {
      nodes,
      discovery,
      ownerOf(key: string) {
        const ring = new HashRing(names);
        const [primary, replica] = ring.owners(Buffer.from(key), 2);
        return {
          primary: nodes.find(({ name }) => name === primary)!,
          replica: nodes.find(({ name }) => name === replica)!,
        };
      },
      close: async () => {
        await Promise.all([discovery.close(), nodeA.close(), nodeB.close()]);
      },
    };
  }

  it("sends `i` only to the primary; the replica gets a `set` of the literal result and never sees `i`", async () => {
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
    try {
      const key = "incr-replicates-as-set";
      const { primary, replica } = cluster.ownerOf(key);

      await client.set(key, "10");
      assert.equal(await client.incr(key, 5), 15);

      // The critical assertion (not just "same final value" — a buggy
      // implementation that replayed `i` on the replica from the same
      // seed would produce the same final byte value and this would pass
      // despite being wrong): the replica must receive the primary's
      // literal result as an ordinary `set`/`s`, and must NEVER itself
      // receive an `i` frame.
      assert.equal(primary.mock.incrCount(), 1, "primary must receive exactly one `i` frame");
      assert.equal(replica.mock.incrCount(), 0, "replica must never receive an `i` frame");
      assert.equal(replica.mock.lastCommand(), "S", "replica must receive the result as a set");
      assert.equal(primary.mock.store.get(key)?.toString("ascii"), "15");
      assert.equal(replica.mock.store.get(key)?.toString("ascii"), "15");
    } finally {
      await client.close();
      await cluster.close();
    }
  });

  it("forwards the primary's remaining TTL to the replica's set", async () => {
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
    try {
      const key = "incr-replicates-ttl";
      const { primary, replica } = cluster.ownerOf(key);

      await client.set(key, "10", 120);
      assert.equal(await client.incr(key), 11);

      assert.equal(primary.mock.incrCount(), 1);
      assert.equal(replica.mock.incrCount(), 0);
      assert.equal(replica.mock.lastCommand(), "S");
      assert.equal(replica.mock.lastSetTtl(), 120, "the replica's set must carry the primary's remaining TTL");
    } finally {
      await client.close();
      await cluster.close();
    }
  });

  it("survives a primary TTL past Number.MAX_SAFE_INTEGER, clamping the replica's set to it (issue #501)", async () => {
    // Regression: a TTL another SDK stored as a u64 above 2^53 (this
    // SDK's encodeSet refuses to send one) came back on the primary's
    // `I` reply and was rejected as an invalid field — which poisoned
    // the whole connection, not just this request. It must parse, incr
    // must resolve, the replica forward must carry the largest TTL this
    // SDK can encode, and the connection must keep working afterwards.
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
    try {
      const key = "incr-u64-ttl";
      const { primary, replica } = cluster.ownerOf(key);

      await client.set(key, "10");
      primary.mock.answerIncrTtlOnce("18446744073709551615");
      assert.equal(await client.incr(key), 11);

      assert.equal(replica.mock.lastCommand(), "S");
      assert.equal(replica.mock.lastSetTtl(), Number.MAX_SAFE_INTEGER, "the replica's set must carry the clamped TTL");
      assert.equal(await client.get(key), "11", "the primary's connection must not have been poisoned");
    } finally {
      await client.close();
      await cluster.close();
    }
  });

  it("never touches the replica on a miss or a non-numeric value — nothing was written", async () => {
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
    try {
      // Deltas, not absolute counts: with only 2 nodes, the two keys below
      // may well share the same primary/replica, so incrCount() must be
      // compared against its own before-value for each key rather than
      // asserted as an absolute total.
      const missKey = "incr-miss";
      const missOwners = cluster.ownerOf(missKey);
      const missPrimaryBefore = missOwners.primary.mock.incrCount();
      const missReplicaBefore = missOwners.replica.mock.incrCount();
      assert.equal(await client.incr(missKey), null);
      assert.equal(missOwners.primary.mock.incrCount(), missPrimaryBefore + 1);
      assert.equal(missOwners.replica.mock.incrCount(), missReplicaBefore);

      const nonNumericKey = "incr-non-numeric";
      await client.set(nonNumericKey, "not-a-number");
      const owners = cluster.ownerOf(nonNumericKey);
      const primaryBefore = owners.primary.mock.incrCount();
      const replicaBefore = owners.replica.mock.incrCount();
      await assert.rejects(client.incr(nonNumericKey), NotNumericError);
      assert.equal(owners.primary.mock.incrCount(), primaryBefore + 1);
      assert.equal(owners.replica.mock.incrCount(), replicaBefore);
      // The replica's copy must be untouched — no set was fanned out for
      // a request nothing was actually written by.
      assert.equal(owners.replica.mock.store.get(nonNumericKey)?.toString("ascii"), "not-a-number");
    } finally {
      await client.close();
      await cluster.close();
    }
  });

  it("decr replicates the same way: one `i` on the primary, a `set` on the replica", async () => {
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
    try {
      const key = "decr-replicates-as-set";
      const { primary, replica } = cluster.ownerOf(key);

      await client.set(key, "10");
      assert.equal(await client.decr(key, 3), 7);

      assert.equal(primary.mock.incrCount(), 1);
      assert.equal(replica.mock.incrCount(), 0);
      assert.equal(replica.mock.lastCommand(), "S");
      assert.equal(replica.mock.store.get(key)?.toString("ascii"), "7");
    } finally {
      await client.close();
      await cluster.close();
    }
  });

  it("forwards the primary's exact digit bytes to the replica past Number.MAX_SAFE_INTEGER, and rejects the caller with CounterOutOfRangeError (issue #224)", async () => {
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
    try {
      const key = "incr-replicates-exact-digits-past-2-53";
      const { primary, replica } = cluster.ownerOf(key);

      // 2^53: exactly representable as a double, but one past it is not —
      // incrementing by 1 lands on 2^53 + 1 (9007199254740993), which
      // `String(Number("9007199254740993"))` rounds back down to
      // "9007199254740992" (JS's ties-to-even rule). Before this fix, a
      // buggy replica forward would send that rounded string instead of
      // the primary's actual result.
      const twoToThe53 = 2n ** 53n;
      await client.set(key, twoToThe53.toString());
      const expected = (twoToThe53 + 1n).toString();

      await assert.rejects(client.incr(key), CounterOutOfRangeError);

      assert.equal(primary.mock.incrCount(), 1, "primary must receive exactly one `i` frame");
      assert.equal(replica.mock.incrCount(), 0, "replica must never receive an `i` frame");
      assert.equal(replica.mock.lastCommand(), "S", "replica must receive the result as a set");
      // The critical assertion: both copies hold the primary's exact
      // digit bytes, never a value rounded through a JS `number`.
      assert.equal(primary.mock.store.get(key)?.toString("ascii"), expected);
      assert.equal(replica.mock.store.get(key)?.toString("ascii"), expected);
    } finally {
      await client.close();
      await cluster.close();
    }
  });

  it("counts a swallowed replica-write failure when the replica is dead, same counter as set/delete", async () => {
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
    try {
      const key = "incr-dead-replica";
      const { primary, replica } = cluster.ownerOf(key);
      await client.set(key, "10");

      await replica.mock.close();
      await waitFor(() => memberConnectionClosed(client, replica.name), "the client to see the FIN");

      assert.equal(client.stats().replicaWriteFailures, 0);
      // A dead replica must not fail the increment — the primary already
      // applied it, so its result is what's returned regardless.
      assert.equal(await client.incr(key), 11);
      assert.equal(client.stats().replicaWriteFailures, 1);
      assert.equal(primary.mock.store.get(key)?.toString("ascii"), "11");
    } finally {
      await client.close();
      await cluster.close().catch(() => {});
    }
  });
});

describe("NanocachedClient getMany/getManyBytes/setMany/setManyBytes against a single node (issues #128/#150/#151)", () => {
  it("returns hits and misses in one call, missing keys simply absent", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.set("a", "1");
        await client.set("c", "3");

        const values = await client.getMany(["a", "b", "c"]);
        assert.equal(values.size, 2);
        assert.equal(values.get("a"), "1");
        assert.equal(values.get("c"), "3");
        assert.equal(values.has("b"), false);
        assert.equal(node.multiGetCount(), 1);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("setMany rejects a ttlSeconds beyond Number.MAX_SAFE_INTEGER before any I/O", async () => {
    // Tenth-pass follow-up (2026-09-04): `set`/`cas` got this check in
    // PR #440 but `setManyInNamespace` kept `Number.isInteger`, which
    // accepts 2 ** 53 and 1e21 — the encoder still rejected them, but only
    // after the node-list refresh and connection setup had already run.
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await assert.rejects(client.setMany({ k: "v" }, 1e21), RangeError);
        await assert.rejects(client.setMany({ k: "v" }, 2 ** 53), RangeError);
        await assert.rejects(client.setManyBytes({ k: Buffer.from("v") }, 2 ** 53), RangeError);
        assert.equal(node.store.has("k"), false);

        // The boundary itself is accepted and reaches the wire.
        await client.setMany({ k: "v" }, Number.MAX_SAFE_INTEGER);
        assert.equal(await client.get("k"), "v");
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("setMany then getMany round trips a shared TTL across the whole batch", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.setMany({ a: "1", b: "2" }, 60);
        assert.equal(node.lastSetTtl(), 60);
        assert.equal(node.multiSetCount(), 1);

        const values = await client.getMany(["a", "b"]);
        assert.equal(values.get("a"), "1");
        assert.equal(values.get("b"), "2");
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("setMany stores a key named __proto__ instead of dropping it from the batch", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        const values: Record<string, string> = Object.create(null) as Record<string, string>;
        values["__proto__"] = "p";
        values.normal = "n";
        await client.setMany(values, 0);
        const read = await client.getMany(["__proto__", "normal"]);
        assert.equal(read.get("__proto__"), "p");
        assert.equal(read.get("normal"), "n");
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("enforces a cumulative decompressed budget across the batch", async () => {
    // Regression (pass-7 audit): the per-value decompression cap can be
    // amplified across a batch. The cumulative budget is lowered here so
    // the guard fires without allocating the real 256 MiB bound.
    const saved = maxMultiGetDecompressedBytes;
    setMaxMultiGetDecompressedBytesForTest(1);
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: node.port }],
        compress: true,
      });
      try {
        await client.set("a", "12");
        await client.set("c", "34");
        await assert.rejects(client.getManyBytes(["a", "c"]), DecompressionError);
      } finally {
        await client.close();
      }
    } finally {
      setMaxMultiGetDecompressedBytesForTest(saved);
      await node.close();
    }
  });

  it("catches the crossing entry against the cumulative budget even when it is the last one", async () => {
    // Regression (pass-9 audit, issue #410a): the cumulative budget used
    // to be checked BEFORE charging the current entry, so the entry that
    // actually crosses the cap always slipped through uncaught — and if
    // it was the last hit in the response, the guard never fired at all.
    // Only one key here, so the crossing entry is necessarily the last
    // (and only) one; charge-then-check must still catch it.
    const saved = maxMultiGetDecompressedBytes;
    setMaxMultiGetDecompressedBytesForTest(1);
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: node.port }],
        compress: true,
      });
      try {
        await client.set("a", "12");
        await assert.rejects(client.getManyBytes(["a"]), DecompressionError);
      } finally {
        await client.close();
      }
    } finally {
      setMaxMultiGetDecompressedBytesForTest(saved);
      await node.close();
    }
  });

  it("does not charge the cumulative decompressed budget when compress is disabled", async () => {
    // Regression (pass-9 audit, issue #410b): the cumulative budget used
    // to be charged and enforced even when the client has compression
    // disabled, so a large uncompressed batch could fail with a
    // misleading "decompression bomb" error. The budget is lowered far
    // below what this batch would need if it were (wrongly) charged.
    const saved = maxMultiGetDecompressedBytes;
    setMaxMultiGetDecompressedBytesForTest(1);
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.set("a", "12");
        await client.set("c", "34");
        const values = await client.getManyBytes(["a", "c"]);
        assert.deepEqual(values.get("a"), Buffer.from("12"));
        assert.deepEqual(values.get("c"), Buffer.from("34"));
      } finally {
        await client.close();
      }
    } finally {
      setMaxMultiGetDecompressedBytesForTest(saved);
      await node.close();
    }
  });

  it("getManyBytes/setManyBytes round-trip raw bytes", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.setManyBytes({ a: Buffer.from([1, 2, 3]) });
        const values = await client.getManyBytes(["a"]);
        assert.deepEqual(values.get("a"), Buffer.from([1, 2, 3]));
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("rejects an empty keys/values input synchronously", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await assert.rejects(client.getMany([]), RangeError);
        await assert.rejects(client.getManyBytes([]), RangeError);
        await assert.rejects(client.setMany({}), RangeError);
        await assert.rejects(client.setManyBytes({}), RangeError);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("splits a batch larger than MAX_BATCH_KEYS into more than one m/o sub-frame, transparently", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        const total = MAX_BATCH_KEYS + 50;
        const values: Record<string, string> = {};
        const keys: string[] = [];
        for (let i = 0; i < total; i++) {
          const key = `key-${i}`;
          keys.push(key);
          values[key] = `value-${i}`;
        }

        await client.setMany(values);
        assert.equal(node.multiSetCount(), 2);

        const got = await client.getMany(keys);
        assert.equal(node.multiGetCount(), 2);
        assert.equal(got.size, total);
        for (const [key, want] of Object.entries(values)) {
          assert.equal(got.get(key), want);
        }
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("works scoped to a namespace, same as get/set/delete", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        const users = client.namespace("users");
        await users.setMany({ "1": "alice", "2": "bob" });
        const values = await users.getMany(["1", "2"]);
        assert.equal(values.get("1"), "alice");
        assert.equal(values.get("2"), "bob");
        // The default namespace is untouched.
        assert.equal((await client.getMany(["1", "2"])).size, 0);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("a per-key W propagates immediately in single mode — no ring to refresh against", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.set("a", "1");
        await client.set("b", "2");
        node.answerMultiWrongNodeTimes("a", 1);

        try {
          await client.getMany(["a", "b"]);
          assert.fail("expected getMany to reject");
        } catch (error) {
          assert.ok(error instanceof PartialWrongNodeError);
          assert.ok(error instanceof WrongNodeError);
          assert.equal((error as PartialWrongNodeError<Map<string, string>>).partialValues.get("b"), "2");
        }
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("getMany and getManyAndTouch keep the wrong-node error when a resolved value is not valid UTF-8, leaving only that value out", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.set("a", "1");
        await client.set("bin", new Uint8Array([0xff, 0xfe, 0x80]));
        await client.set("c", "3");

        for (const read of [() => client.getMany(["a", "bin", "c"]), () => client.getManyAndTouch(["a", "bin", "c"], 60)]) {
          node.answerMultiWrongNodeTimes("a", 1);
          try {
            await read();
            assert.fail("expected the read to reject");
          } catch (error) {
            assert.ok(error instanceof PartialWrongNodeError, `expected PartialWrongNodeError, got ${String(error)}`);
            const partial = (error as PartialWrongNodeError<Map<string, string>>).partialValues;
            assert.equal(partial.get("c"), "3");
            assert.ok(!partial.has("bin"), "the non-UTF-8 value must be left out, not decoded lossily");
            assert.ok(!partial.has("a"));
          }
        }
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("getMany keeps PartialConnectionLostError when a resolved value is not valid UTF-8, leaving only that value out", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        const count = 50;
        const keySize = 25_000;
        const keys: string[] = [];
        for (let i = 0; i < count; i++) keys.push(`${"k".repeat(keySize)}-${i}`);
        const values: Record<string, string> = {};
        for (const key of keys) values[key] = `v-${key.slice(-3)}`;
        await client.setMany(values);
        await client.set(keys[0], new Uint8Array([0xff, 0xfe]));

        const connection: any = (client as any).target.connection;
        const originalMultiGet = connection.multiGet.bind(connection);
        let calls = 0;
        mock.method(connection, "multiGet", (...args: unknown[]) => {
          calls++;
          if (calls === 1) return originalMultiGet(...args);
          return Promise.reject(new ConnectionLostError("nanocached: chunk 2 connection lost"));
        });

        try {
          await client.getMany(keys);
          assert.fail("expected getMany to reject");
        } catch (error) {
          assert.ok(error instanceof PartialConnectionLostError, `expected PartialConnectionLostError, got ${String(error)}`);
          const partial = (error as PartialConnectionLostError<Map<string, string>>).partialValues;
          assert.ok(partial.size > 0 && partial.size < count);
          assert.ok(!partial.has(keys[0]), "the non-UTF-8 value must be left out");
          for (const [key, value] of partial) assert.equal(value, values[key]);
        }
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("getManyBytes decompresses each value when compress is enabled (issue #294)", async () => {
    // Regression: getManyBytes' single/proxy-mode branch used to put the
    // raw, marker-prefixed wire bytes straight into the result map,
    // skipping the decompression getBytes itself applies.
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: node.port }],
        compress: true,
        compressionThreshold: 64,
      });
      try {
        const value = Buffer.from("x".repeat(1000), "utf8");
        await client.setManyBytes({ a: value });

        const stored = node.store.get("a")!;
        assert.equal(stored[0], 0x01, "expected the DEFLATE marker byte on the wire");
        assert.ok(stored.length < value.length, "a highly repetitive value must actually shrink on the wire");

        const values = await client.getManyBytes(["a"]);
        assert.deepEqual(values.get("a"), value);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("getMany decompresses a large string when compress is enabled (issue #294)", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: node.port }],
        compress: true,
        compressionThreshold: 64,
      });
      try {
        const value = "y".repeat(5000);
        await client.setMany({ a: value });

        const stored = node.store.get("a")!;
        assert.equal(stored[0], 0x01, "expected the DEFLATE marker byte on the wire");

        const values = await client.getMany(["a"]);
        assert.equal(values.get("a"), value);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("round-trips a mixed batch of compressed and below-threshold values (issue #294)", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: node.port }],
        compress: true,
        compressionThreshold: 256,
      });
      try {
        const big = "z".repeat(2000);
        const small = "short";
        await client.setMany({ big, small });

        assert.equal(node.store.get("big")![0], 0x01, "big value should have compressed on the wire");
        assert.equal(node.store.get("small")![0], 0x00, "small value should stay below the compression threshold");

        const values = await client.getMany(["big", "small"]);
        assert.equal(values.get("big"), big);
        assert.equal(values.get("small"), small);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });
});

describe("NanocachedClient batch chunking cumulative byte bound (issue #222)", () => {
  // Regression for issue #222: MAX_BATCH_KEYS alone bounds a batch by key
  // count, but a batch of individually-valid pairs can still sum well past
  // MAX_REQUEST_BYTES (the server's own per-request cap) while staying far
  // under MAX_BATCH_KEYS by count — e.g. 400 keys x 5 KiB values. Sending
  // that as one `o`/`m` frame would make the real server (src/server.rs's
  // request_is_too_large) drop the connection with no reply at all, which
  // the SDK would otherwise see as a misleading ConnectionLost/WrongNode.

  it("splits a setManyBytes batch of individually valid pairs whose cumulative bytes exceed MAX_REQUEST_BYTES into several o sub-frames, each within the cap", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        const count = 50;
        const valueSize = 50_000; // each pair, alone, is nowhere near MAX_REQUEST_BYTES
        assert.ok(count < MAX_BATCH_KEYS, "count alone must not explain the split");
        assert.ok(count * valueSize > MAX_REQUEST_BYTES, "cumulative bytes must exceed the cap");

        const values: Record<string, Uint8Array> = {};
        const keys: string[] = [];
        for (let i = 0; i < count; i++) {
          const key = `key-${i}`;
          keys.push(key);
          values[key] = Buffer.alloc(valueSize, i % 256);
        }

        await client.setManyBytes(values);
        assert.ok(node.multiSetCount() > 1, "expected more than one o sub-frame");
        for (const frameBytes of node.multiSetFrameBytes()) {
          assert.ok(frameBytes <= MAX_REQUEST_BYTES, `sub-frame of ${frameBytes} bytes exceeds MAX_REQUEST_BYTES`);
        }

        const got = await client.getManyBytes(keys);
        assert.equal(got.size, count);
        for (const key of keys) {
          assert.deepEqual(got.get(key), values[key]);
        }
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("splits a getMany call over large keys whose cumulative bytes exceed MAX_REQUEST_BYTES into several m sub-frames, each within the cap", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        const count = 50;
        const keySize = 25_000; // each key, alone, is nowhere near MAX_REQUEST_BYTES
        assert.ok(count < MAX_BATCH_KEYS, "count alone must not explain the split");
        assert.ok(count * keySize > MAX_REQUEST_BYTES, "cumulative bytes must exceed the cap");

        const values: Record<string, string> = {};
        const keys: string[] = [];
        for (let i = 0; i < count; i++) {
          const key = `${"k".repeat(keySize)}-${i}`;
          keys.push(key);
          values[key] = `value-${i}`;
        }
        await client.setMany(values);

        const got = await client.getMany(keys);
        assert.ok(node.multiGetCount() > 1, "expected more than one m sub-frame");
        for (const frameBytes of node.multiGetFrameBytes()) {
          assert.ok(frameBytes <= MAX_REQUEST_BYTES, `sub-frame of ${frameBytes} bytes exceeds MAX_REQUEST_BYTES`);
        }
        assert.equal(got.size, count);
        for (const key of keys) {
          assert.equal(got.get(key), values[key]);
        }
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("splits exactly MAX_BATCH_KEYS entries near MAX_REQUEST_BYTES into o sub-frames each still under 1 MiB, once their own header fields are counted honestly", async () => {
    // Regression for the follow-up to issue #222: bounding a sub-frame by
    // namespace+key+value bytes alone (ignoring the header field(s) each
    // entry itself adds — " <keyLen> <valLen>" per entry for `o`) isn't
    // honest enough once a batch actually reaches MAX_BATCH_KEYS. Sized so
    // the raw namespace+key+value total sits *under* MAX_REQUEST_BYTES
    // (1,048,290 <= 1,048,320) at exactly MAX_BATCH_KEYS (400) entries —
    // a chunker that ignored per-entry header cost would have judged this
    // batch as fitting in one `o` frame — yet the real wire frame (header
    // line included) comes to ~1,051,098 bytes, over the server's actual
    // 1 MiB request cap. multiSetEntryCost/MULTI_FRAME_HEADER_SLACK
    // (protocol.ts) must therefore still force a split here.
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        const count = MAX_BATCH_KEYS; // 400 — the split can't be explained by key count alone
        const valueSize = 2614;

        const values: Record<string, Uint8Array> = {};
        const keys: string[] = [];
        let rawTotal = 0;
        for (let i = 0; i < count; i++) {
          const key = `key-${i}`;
          keys.push(key);
          values[key] = Buffer.alloc(valueSize, i % 256);
          rawTotal += Buffer.byteLength(key, "utf8") + valueSize;
        }
        assert.ok(
          rawTotal <= MAX_REQUEST_BYTES,
          "raw namespace+key+value bytes alone must still fit — the header is what pushes this over",
        );

        await client.setManyBytes(values);
        assert.ok(
          node.multiSetCount() > 1,
          "expected more than one o sub-frame despite fitting MAX_BATCH_KEYS and raw MAX_REQUEST_BYTES",
        );
        for (const frameBytes of node.multiSetFrameBytes()) {
          assert.ok(frameBytes < 1024 * 1024, `sub-frame of ${frameBytes} bytes exceeds the server's 1 MiB request cap`);
        }

        const got = await client.getManyBytes(keys);
        assert.equal(got.size, count);
        for (const key of keys) {
          assert.deepEqual(got.get(key), values[key]);
        }
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });
});

describe("NanocachedClient o/y chunks stay under the 64 MiB namespace x keys limit (issue #1726)", () => {
  // The node rejects an `o`/`y` frame whose namespace length times key count
  // exceeds 64 MiB (`En`, then closes the connection). 170,000 x 400 keys is
  // 68,000,000 > 67,108,864, so the 400-key chunk has to be split at 394.
  const LIMIT = 64 * 1024 * 1024;
  const namespace = "n".repeat(170_000);
  const keys = Array.from({ length: 400 }, (_, i) => `key-${i}`);

  it("splits a multi-set so no o frame passes the limit", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.namespace(namespace).setMany(Object.fromEntries(keys.map((k) => [k, "v"])));
        const counts = node.multiSetKeyCounts();
        assert.equal(
          counts.reduce((a, b) => a + b, 0),
          400,
        );
        for (const count of counts) assert.ok(count * 170_000 <= LIMIT, `o frame of ${count} keys passes the limit`);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("splits a touch-many so no y frame passes the limit", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.namespace(namespace).touchMany(keys, 60);
        const frames = node.multiTouchFrames();
        assert.equal(
          frames.reduce((a, f) => a + f.keys.length, 0),
          400,
        );
        for (const frame of frames)
          assert.ok(frame.keys.length * 170_000 <= LIMIT, `y frame of ${frame.keys.length} keys passes the limit`);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });
});

describe("NanocachedClient chunked batch partial success on connection loss (issue #411)", () => {
  // A batch that spans more than one m/o sub-frame (see the two describe
  // blocks above) used to silently discard every earlier, already-
  // successful chunk's results whenever a later chunk's connection died —
  // the bare ConnectionLostError (or raw Node socket error) that killed
  // the later chunk propagated alone, wrongly implying nothing had been
  // read or written at all. These intercept the single/proxy-mode
  // connection's own multiGet/multiSet after letting the first call
  // through for real (so chunk 1 genuinely lands on the mock node), and
  // reject the second call the way a dead connection would — proving
  // multiGetChunked/multiSetChunked themselves now preserve the earlier
  // chunk(s) instead of the caller (getManyBytesInNamespace/
  // setManyInNamespace) ever seeing a bare, information-losing error.

  it("setManyBytes: a connection failure on chunk 2 surfaces PartialConnectionLostError naming chunk 1's already-stored keys", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        // Establishes the single connection this test then hooks.
        await client.set("warmup", "1");

        const count = 50;
        const valueSize = 50_000; // count * valueSize far exceeds MAX_REQUEST_BYTES (~1 MiB)
        assert.ok(count * valueSize > MAX_REQUEST_BYTES, "cumulative bytes must force more than one o sub-frame");
        const values: Record<string, Uint8Array> = {};
        const keys: string[] = [];
        for (let i = 0; i < count; i++) {
          const key = `key-${i}`;
          keys.push(key);
          values[key] = Buffer.alloc(valueSize, i % 256);
        }

        const connection: any = (client as any).target.connection;
        const originalMultiSet = connection.multiSet.bind(connection);
        let calls = 0;
        mock.method(connection, "multiSet", (...args: unknown[]) => {
          calls++;
          if (calls === 1) return originalMultiSet(...args);
          return Promise.reject(new ConnectionLostError("nanocached: chunk 2 connection lost"));
        });

        try {
          await client.setManyBytes(values);
          assert.fail("expected setManyBytes to reject");
        } catch (error) {
          assert.ok(error instanceof PartialConnectionLostError, `expected PartialConnectionLostError, got ${String(error)}`);
          assert.ok(error instanceof ConnectionLostError);
          const stored = (error as PartialConnectionLostError<string[]>).partialValues;
          assert.ok(stored.length > 0, "expected chunk 1's keys to be preserved");
          assert.ok(stored.length < count, "expected fewer than every key — chunk 2's keys must not appear");
          for (const key of stored) {
            assert.ok(node.store.has(key), `expected ${key} (reported stored) to actually be on the node`);
          }
        }
        assert.equal(calls, 2, "test setup: expected exactly chunk 1 (through) and chunk 2 (rejected) to run");
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("setManyBytes: a node's En on chunk 2 keeps its cause on the PartialConnectionLostError", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.set("warmup", "1");
        const count = 50;
        const valueSize = 50_000;
        assert.ok(count * valueSize > MAX_REQUEST_BYTES, "cumulative bytes must force more than one o sub-frame");
        const values: Record<string, Uint8Array> = {};
        for (let i = 0; i < count; i++) values[`key-${i}`] = Buffer.alloc(valueSize, i % 256);

        const connection: any = (client as any).target.connection;
        const originalMultiSet = connection.multiSet.bind(connection);
        let calls = 0;
        // The shape Connection gives a request the node answered `En`.
        mock.method(connection, "multiSet", (...args: unknown[]) => {
          calls++;
          if (calls === 1) return originalMultiSet(...args);
          const rejected = new ServerRejectedError();
          return Promise.reject(
            new ConnectionLostError(`nanocached: connection closed: ${rejected.message}`, { cause: rejected }),
          );
        });

        const error = await client.setManyBytes(values).then(
          () => assert.fail("expected setManyBytes to reject"),
          (error: unknown) => error,
        );
        assert.ok(error instanceof PartialConnectionLostError, `expected PartialConnectionLostError, got ${String(error)}`);
        assert.ok((error as PartialConnectionLostError<string[]>).partialValues.length > 0, "chunk 1's keys were not kept");
        assert.ok(wasRejectedByServer(error), "the En cause was lost");
        assert.equal(calls, 2);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("getManyBytes: a connection failure on chunk 2 surfaces PartialConnectionLostError carrying chunk 1's already-fetched values", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        const count = 50;
        const keySize = 25_000; // count * keySize far exceeds MAX_REQUEST_BYTES (~1 MiB)
        assert.ok(count * keySize > MAX_REQUEST_BYTES, "cumulative bytes must force more than one m sub-frame");
        const values: Record<string, string> = {};
        const keys: string[] = [];
        for (let i = 0; i < count; i++) {
          const key = `${"k".repeat(keySize)}-${i}`;
          keys.push(key);
          values[key] = `value-${i}`;
        }
        await client.setMany(values); // establishes the single connection this test then hooks

        const connection: any = (client as any).target.connection;
        const originalMultiGet = connection.multiGet.bind(connection);
        let calls = 0;
        mock.method(connection, "multiGet", (...args: unknown[]) => {
          calls++;
          if (calls === 1) return originalMultiGet(...args);
          return Promise.reject(new ConnectionLostError("nanocached: chunk 2 connection lost"));
        });

        try {
          await client.getManyBytes(keys);
          assert.fail("expected getManyBytes to reject");
        } catch (error) {
          assert.ok(error instanceof PartialConnectionLostError, `expected PartialConnectionLostError, got ${String(error)}`);
          assert.ok(error instanceof ConnectionLostError);
          const partial = (error as PartialConnectionLostError<Map<string, Buffer>>).partialValues;
          assert.ok(partial.size > 0, "expected chunk 1's values to be preserved");
          assert.ok(partial.size < count, "expected fewer than every key — chunk 2's keys must not appear");
          for (const [key, value] of partial) {
            assert.deepEqual(value, Buffer.from(values[key], "utf8"));
          }
        }
        assert.equal(calls, 2, "test setup: expected exactly chunk 1 (through) and chunk 2 (rejected) to run");
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("getMany: the same connection failure decodes PartialConnectionLostError's partialValues, mirroring PartialWrongNodeError", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        const count = 50;
        const keySize = 25_000;
        const values: Record<string, string> = {};
        const keys: string[] = [];
        for (let i = 0; i < count; i++) {
          const key = `${"k".repeat(keySize)}-${i}`;
          keys.push(key);
          values[key] = `value-${i}`;
        }
        await client.setMany(values);

        const connection: any = (client as any).target.connection;
        const originalMultiGet = connection.multiGet.bind(connection);
        let calls = 0;
        mock.method(connection, "multiGet", (...args: unknown[]) => {
          calls++;
          if (calls === 1) return originalMultiGet(...args);
          return Promise.reject(new ConnectionLostError("nanocached: chunk 2 connection lost"));
        });

        try {
          await client.getMany(keys);
          assert.fail("expected getMany to reject");
        } catch (error) {
          assert.ok(error instanceof PartialConnectionLostError);
          const partial = (error as PartialConnectionLostError<Map<string, string>>).partialValues;
          assert.ok(partial.size > 0 && partial.size < count);
          for (const [key, value] of partial) assert.equal(value, values[key]);
        }
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("a connection failure on chunk 1 (nothing succeeded yet) still propagates as a plain ConnectionLostError, not Partial", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.set("warmup", "1"); // establishes the single connection this test then hooks

        const connection: any = (client as any).target.connection;
        mock.method(connection, "multiSet", () => Promise.reject(new ConnectionLostError("nanocached: chunk 1 connection lost")));

        await assert.rejects(client.setManyBytes({ a: Buffer.from("1"), b: Buffer.from("2") }), (error: unknown) => {
          assert.ok(error instanceof ConnectionLostError);
          assert.ok(!(error instanceof PartialConnectionLostError), "chunk 1 has no partial data worth wrapping");
          return true;
        });
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });
});

describe("NanocachedClient getManyBytes cumulative response size bound (issue #207)", () => {
  // MULTI_GET_TUNING exists only so these tests can shrink it, mirroring
  // REQUEST_TIMEOUT_TUNING above.
  const defaultMaxResponseBytes = MULTI_GET_TUNING.maxResponseBytes;
  afterEach(() => {
    MULTI_GET_TUNING.maxResponseBytes = defaultMaxResponseBytes;
  });

  it("rejects and poisons the connection when a reply's combined hit bytes exceed the bound", async () => {
    // Regression for issue #207 (follow-up to issue #179/PR #201, the
    // Java fix): the per-value length cap alone doesn't bound an `M`
    // reply's total size — a node could still answer a multi-get with
    // many maximally-sized hits and force a huge allocation from one
    // reply. Same poison-then-redial contract as the other desync
    // regressions above (e.g. "a malformed value length poisons the
    // connection and the next request redials").
    const node = await startMockNode();
    try {
      MULTI_GET_TUNING.maxResponseBytes = 3;
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.setManyBytes({ a: Buffer.from([1, 2]), b: Buffer.from([3, 4]) }); // combined 4 bytes > bound of 3

        await assert.rejects(client.getManyBytes(["a", "b"]), /multi-get response exceeds 3 bytes/);

        // The poisoned connection is replaced lazily; the next request
        // transparently redials.
        assert.deepEqual(await client.getBytes("a"), Buffer.from([1, 2]));
        assert.equal(node.connectionCount(), 2);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("still resolves normally when a reply's combined hit bytes sit right at the bound", async () => {
    const node = await startMockNode();
    try {
      MULTI_GET_TUNING.maxResponseBytes = 4;
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.setManyBytes({ a: Buffer.from([1, 2]), b: Buffer.from([3, 4]) }); // combined exactly 4 bytes

        const values = await client.getManyBytes(["a", "b"]);
        assert.deepEqual(values.get("a"), Buffer.from([1, 2]));
        assert.deepEqual(values.get("b"), Buffer.from([3, 4]));
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });
});

describe("NanocachedClient getMany/getManyBytes/setMany/setManyBytes cluster replication (issues #128/#150/#151)", () => {
  const names = ["5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6", "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47"];

  async function startReplicatedCluster(replication = 2) {
    const [nodeA, nodeB] = await Promise.all([startMockNode(), startMockNode()]);
    const nodes = [
      { name: names[0], mock: nodeA },
      { name: names[1], mock: nodeB },
    ];
    const discovery = await startMockDiscovery(
      nodes.map(({ name, mock }) => ({ name, address: mock.address })),
      { replication },
    );

    return {
      nodes,
      discovery,
      ownerOf(key: string) {
        const ring = new HashRing(names);
        const [primary] = ring.owners(Buffer.from(key), replication);
        return nodes.find(({ name }) => name === primary)!;
      },
      close: async () => {
        await Promise.all([discovery.close(), nodeA.close(), nodeB.close()]);
      },
    };
  }

  function keyWithPrimary(name: string, replication = 2): string {
    const ring = new HashRing(names);
    for (let i = 0; i < 1000; i++) {
      const key = `key-${i}`;
      if (ring.owners(Buffer.from(key), replication)[0] === name) return key;
    }
    throw new Error(`no key routes to ${name}`);
  }

  // issue #390: multiGetPass's catch was the file's one swallow site
  // without the isSwallowable discrimination — a genuine programming
  // error thrown from the leg was folded into the per-key retry list and
  // finally misreported as PartialWrongNodeError (stale routing). It
  // must propagate, exactly as multiSetPass's guarded catch already
  // does.
  it("getMany propagates a programming error from a leg instead of misreporting it as stale routing", async () => {
    const cluster = await startReplicatedCluster(1);
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
    try {
      await client.setMany({ a: "1" });
      const boom = new TypeError("boom: a genuine bug in the SDK");
      (client as unknown as { multiGetChunked: () => never }).multiGetChunked = () => {
        throw boom;
      };
      await assert.rejects(client.getMany(["a"]), (error: unknown) => {
        assert.equal(error, boom);
        assert.ok(!(error instanceof PartialWrongNodeError));
        return true;
      });
    } finally {
      await client.close();
      await cluster.close();
    }
  });

  it("splits a batch across owners by primary and reassembles it in caller order", async () => {
    const cluster = await startReplicatedCluster(1);
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
    try {
      const values: Record<string, string> = {};
      const keys: string[] = [];
      for (let i = 0; i < 20; i++) {
        const key = `key-${i}`;
        keys.push(key);
        values[key] = `value-${i}`;
      }
      await client.setMany(values);

      const got = await client.getMany(keys);
      for (const [key, want] of Object.entries(values)) {
        assert.equal(got.get(key), want);
      }

      // With 20 keys spread over 2 owners by HRW, both nodes should have
      // answered at least one `m` — proving the batch really was split by
      // owner rather than all sent to a single node.
      for (const { mock } of cluster.nodes) {
        assert.ok(mock.multiGetCount() > 0, "expected every node to receive at least one m frame");
      }
    } finally {
      await client.close();
      await cluster.close();
    }
  });

  it("stores on every owner with replication 2", async () => {
    const cluster = await startReplicatedCluster(2);
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
    try {
      const values: Record<string, string> = {};
      const keys: string[] = [];
      for (let i = 0; i < 10; i++) {
        const key = `key-${i}`;
        keys.push(key);
        values[key] = `value-${i}`;
      }
      await client.setMany(values);

      for (const key of keys) {
        for (const { mock } of cluster.nodes) {
          assert.ok(mock.store.has(key), `expected ${key} on every owner`);
        }
      }
    } finally {
      await client.close();
      await cluster.close();
    }
  });

  it("sends exactly one o sub-frame to a node that is primary for one key and replica for another", async () => {
    const cluster = await startReplicatedCluster(2);
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
    try {
      const keyA = keyWithPrimary(names[0]);
      const keyB = keyWithPrimary(names[1]);

      await client.setMany({ [keyA]: "va", [keyB]: "vb" });

      for (const { mock } of cluster.nodes) {
        assert.equal(mock.multiSetCount(), 1, "expected one sub-frame covering both its primary and replica key");
        assert.ok(mock.store.has(keyA) && mock.store.has(keyB));
      }
    } finally {
      await client.close();
      await cluster.close();
    }
  });

  it("recovers a per-key W after one forced refresh", async () => {
    const cluster = await startReplicatedCluster(1);
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
    try {
      const wrongKey = "wrong-key";
      const okKey = "ok-key";
      await client.set(wrongKey, "w");
      await client.set(okKey, "ok");

      const owner = cluster.ownerOf(wrongKey);
      owner.mock.answerMultiWrongNodeTimes(wrongKey, 1);

      const values = await client.getMany([wrongKey, okKey]);
      assert.equal(values.get(wrongKey), "w");
      assert.equal(values.get(okKey), "ok");
    } finally {
      await client.close();
      await cluster.close();
    }
  });

  it("reads a key from its next owner when its primary is unreachable", async () => {
    // A primary that cannot be reached at the connection level (here a
    // closed port; in the field a dead node, or a certificate this client
    // cannot verify) must not fail the keys it owns: with R=2 the replica
    // holds them, and a single get would already have fallen over to it.
    // Discovery is left as it is — the client's ring still names the dead
    // node as primary.
    const cluster = await startReplicatedCluster(2);
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
    let deadClosed = false;
    try {
      const values: Record<string, string> = {};
      const keys: string[] = [];
      for (let i = 0; i < 24; i++) {
        const key = `key-${i}`;
        keys.push(key);
        values[key] = `value-${i}`;
      }
      await client.setMany(values);
      const dead = cluster.nodes[0];
      const ring = new HashRing(names);
      assert.ok(
        keys.some((key) => ring.owners(Buffer.from(key), 2)[0] === dead.name),
        "the key set must give the dead node some primaries",
      );
      await dead.mock.close();
      deadClosed = true;
      await waitFor(() => (client as any).target.members.get(dead.name).connection.isClosed(), "the client to see the FIN");

      const got = await client.getMany(keys);
      assert.deepEqual(Object.fromEntries(got), values);
    } finally {
      await client.close();
      await Promise.all([
        cluster.discovery.close(),
        cluster.nodes[1].mock.close(),
        deadClosed ? Promise.resolve() : cluster.nodes[0].mock.close(),
      ]);
    }
  });

  it("reports an unreachable owner as a connection loss, not as wrong-node", async () => {
    // R=1: the only owner of some keys is gone. Nothing answered `W`, so
    // the error must not be the wrong-node one; the keys the live node
    // owns are still returned, attached to the error.
    const cluster = await startReplicatedCluster(1);
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
    let deadClosed = false;
    try {
      const values: Record<string, string> = {};
      const keys: string[] = [];
      for (let i = 0; i < 24; i++) {
        const key = `key-${i}`;
        keys.push(key);
        values[key] = `value-${i}`;
      }
      await client.setMany(values);
      const [dead, live] = cluster.nodes;
      const ring = new HashRing(names);
      const liveValues = Object.fromEntries(
        Object.entries(values).filter(([key]) => ring.owners(Buffer.from(key), 1)[0] === live.name),
      );
      const liveCount = Object.keys(liveValues).length;
      assert.ok(liveCount > 0 && liveCount < keys.length, "both nodes must own some keys");
      await dead.mock.close();
      deadClosed = true;
      await waitFor(() => (client as any).target.members.get(dead.name).connection.isClosed(), "the client to see the FIN");

      try {
        await client.getMany(keys);
        assert.fail("expected getMany to reject");
      } catch (error) {
        assert.ok(error instanceof PartialConnectionLostError, `expected PartialConnectionLostError, got ${String(error)}`);
        assert.ok(!(error instanceof WrongNodeError));
        const partial = (error as PartialConnectionLostError<Map<string, string>>).partialValues;
        assert.deepEqual(Object.fromEntries(partial), liveValues);
        assert.match((error as Error).message, /could not reach any owner of \d+ of 24 keys/);
      }
    } finally {
      await client.close();
      await Promise.all([
        cluster.discovery.close(),
        cluster.nodes[1].mock.close(),
        deadClosed ? Promise.resolve() : cluster.nodes[0].mock.close(),
      ]);
    }
  });

  it("degrades to a partial map wrapped in PartialWrongNodeError when a per-key W persists", async () => {
    const cluster = await startReplicatedCluster(1);
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
    try {
      const wrongKey = "wrong-key";
      const okKey = "ok-key";
      await client.set(wrongKey, "w");
      await client.set(okKey, "ok");

      const owner = cluster.ownerOf(wrongKey);
      owner.mock.answerMultiWrongNodeTimes(wrongKey, 2); // survives the initial pass AND the one retry

      try {
        await client.getMany([wrongKey, okKey]);
        assert.fail("expected getMany to reject");
      } catch (error) {
        assert.ok(error instanceof PartialWrongNodeError);
        assert.ok(error instanceof WrongNodeError);
        const partial = (error as PartialWrongNodeError<Map<string, string>>).partialValues;
        assert.equal(partial.get(okKey), "ok");
        assert.equal(partial.has(wrongKey), false);
      }
    } finally {
      await client.close();
      await cluster.close();
    }
  });

  it("setMany recovers a per-key W after one forced refresh", async () => {
    const cluster = await startReplicatedCluster(1);
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
    try {
      const wrongKey = "wrong-key";
      const okKey = "ok-key";
      const owner = cluster.ownerOf(wrongKey);
      owner.mock.answerMultiWrongNodeTimes(wrongKey, 1);

      await client.setMany({ [wrongKey]: "w", [okKey]: "ok" });

      assert.ok(owner.mock.store.has(wrongKey));
      assert.ok(owner.mock.store.has(okKey));
    } finally {
      await client.close();
      await cluster.close();
    }
  });

  it("setMany reports a key stored when its acknowledging replica becomes the primary", async () => {
    // R=2 over {a, b, c}, c unreachable. The first key's primary a
    // answers W and its replica b acknowledges; a then leaves the
    // roster, so after the refresh the key's owners are [b, c]: b,
    // already acknowledged, is not sent the key again — and used to go
    // unrecorded as its primary. The second key's primary is c on both
    // passes, which is what makes setMany throw at all: the first key
    // must be among the keys reported stored.
    const names = [
      "aaaaaaaa-1b3d-4e6f-8a90-c1d2e3f4a5b6",
      "bbbbbbbb-7e2c-4f58-9b31-6a8d0c9e2f47",
      "cccccccc-3c1a-4d7e-9f20-8b6c5d4e3f21",
    ];
    const [nodeA, nodeB] = await Promise.all([startMockNode(), startMockNode()]);
    const listed = [
      { name: names[0], address: nodeA.address },
      { name: names[1], address: nodeB.address },
      { name: names[2], address: `127.0.0.1:${unreachablePort()}` },
    ];
    const discovery = await startMockDiscovery(listed, { replication: 2 });
    try {
      const before = new HashRing(names);
      const owners = (key: string) => before.owners(Buffer.from(key), 2);
      const candidates = Array.from({ length: 10_000 }, (_, i) => `key-${i}`);
      const promotedKey = candidates.find((key) => owners(key)[0] === names[0] && owners(key)[1] === names[1])!;
      const unreachableKey = candidates.find((key) => owners(key)[0] === names[2])!;
      nodeA.answerMultiWrongNodeTimes(promotedKey, 1);

      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }] });
      try {
        // The refresh the W triggers finds a gone.
        discovery.setNodes(listed.slice(1));
        await assert.rejects(client.setMany({ [promotedKey]: "v", [unreachableKey]: "w" }), (error: unknown) => {
          assert.ok(error instanceof PartialConnectionLostError, `got ${String(error)}`);
          assert.deepEqual(error.partialValues, [promotedKey], "the key's acknowledging replica is its primary now");
          return true;
        });
        assert.ok(nodeB.store.has(promotedKey));
      } finally {
        await client.close();
      }
    } finally {
      await Promise.all([discovery.close(), nodeA.close(), nodeB.close()]);
    }
  });

  it("setMany throws plain WrongNodeError (no partial payload) when a per-key W persists", async () => {
    const cluster = await startReplicatedCluster(1);
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
    try {
      const wrongKey = "wrong-key";
      const owner = cluster.ownerOf(wrongKey);
      owner.mock.answerMultiWrongNodeTimes(wrongKey, 2);

      await assert.rejects(client.setMany({ [wrongKey]: "w", "ok-key": "ok" }), (error: unknown) => {
        assert.ok(error instanceof WrongNodeError);
        assert.ok(!(error instanceof PartialWrongNodeError));
        return true;
      });
    } finally {
      await client.close();
      await cluster.close();
    }
  });

  it("decompresses every value in a cluster-mode batch when compress is enabled (issue #294)", async () => {
    // Regression: multiGetPass — the cluster-mode fan-out getManyBytes
    // uses once a target is a real ring, not a single node/proxy — used
    // to splice the raw, marker-prefixed wire bytes into the result map
    // too.
    const cluster = await startReplicatedCluster(1);
    const client = await NanocachedClient.connect({
      addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }],
      compress: true,
      compressionThreshold: 64,
    });
    try {
      const values: Record<string, string> = {};
      const keys: string[] = [];
      for (let i = 0; i < 10; i++) {
        const key = `key-${i}`;
        keys.push(key);
        values[key] = `value-${i}-`.repeat(50);
      }
      await client.setMany(values);

      // At least one owner must have actually compressed a value on the
      // wire, or this test isn't exercising the decompression path.
      const compressedSomewhere = cluster.nodes.some(({ mock }) =>
        keys.some((key) => mock.store.has(key) && mock.store.get(key)![0] === 0x01),
      );
      assert.ok(compressedSomewhere, "expected at least one value to compress on the wire");

      const got = await client.getMany(keys);
      for (const [key, want] of Object.entries(values)) {
        assert.equal(got.get(key), want);
      }
    } finally {
      await client.close();
      await cluster.close();
    }
  });
});

describe("NanocachedClient compare-and-set cluster replication (issue #141) — primary evaluates, replicas get the result via set/delete", () => {
  const names = ["5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6", "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47"];

  async function startReplicatedCluster() {
    const [nodeA, nodeB] = await Promise.all([startMockNode(), startMockNode()]);
    const nodes = [
      { name: names[0], mock: nodeA },
      { name: names[1], mock: nodeB },
    ];
    const discovery = await startMockDiscovery(
      nodes.map(({ name, mock }) => ({ name, address: mock.address })),
      { replication: 2 },
    );

    return {
      nodes,
      discovery,
      ownerOf(key: string) {
        const ring = new HashRing(names);
        const [primary, replica] = ring.owners(Buffer.from(key), 2);
        return {
          primary: nodes.find(({ name }) => name === primary)!,
          replica: nodes.find(({ name }) => name === replica)!,
        };
      },
      close: async () => {
        await Promise.all([discovery.close(), nodeA.close(), nodeB.close()]);
      },
    };
  }

  it("putIfAbsent: sends `k` only to the primary; the replica gets a `set` of the literal result and never sees `k`", async () => {
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
    try {
      const key = "cas-putifabsent-replicates-as-set";
      const { primary, replica } = cluster.ownerOf(key);

      assert.equal(await client.putIfAbsent(key, "v1"), true);

      // The critical assertion — not just "same final value" (a buggy
      // implementation replaying `k` on the replica could coincidentally
      // agree): the replica must receive the primary's literal result as
      // an ordinary `set`/`s`, and must NEVER itself receive a `k` frame.
      assert.equal(primary.mock.casCount(), 1, "primary must receive exactly one `k` frame");
      assert.equal(replica.mock.casCount(), 0, "replica must never receive a `k` frame");
      assert.equal(replica.mock.lastCommand(), "S", "replica must receive the result as a set");
      assert.equal(primary.mock.store.get(key)?.toString("utf8"), "v1");
      assert.equal(replica.mock.store.get(key)?.toString("utf8"), "v1");
    } finally {
      await client.close();
      await cluster.close();
    }
  });

  it("replace: sends `k` only to the primary; the replica gets a `set` of the literal new value and never sees `k`", async () => {
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
    try {
      const key = "cas-replace-replicates-as-set";
      const { primary, replica } = cluster.ownerOf(key);

      await client.set(key, "v1", 120);
      const { token } = (await client.getWithToken(key))!;

      assert.equal(await client.replace(key, token, "v2", 120), true);

      assert.equal(primary.mock.casCount(), 1, "primary must receive exactly one `k` frame");
      assert.equal(replica.mock.casCount(), 0, "replica must never receive a `k` frame");
      assert.equal(replica.mock.lastCommand(), "S", "replica must receive the result as a set");
      assert.equal(replica.mock.lastSetTtl(), 120, "the replica's set must carry the same TTL");
      assert.equal(primary.mock.store.get(key)?.toString("utf8"), "v2");
      assert.equal(replica.mock.store.get(key)?.toString("utf8"), "v2");
    } finally {
      await client.close();
      await cluster.close();
    }
  });

  it("deleteIfMatches: sends `x` only to the primary; the replica gets a plain `delete` and never sees `x`", async () => {
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
    try {
      const key = "cas-delete-replicates-as-delete";
      const { primary, replica } = cluster.ownerOf(key);

      await client.set(key, "v1");
      const { token } = (await client.getWithToken(key))!;

      assert.equal(await client.deleteIfMatches(key, token), true);

      assert.equal(primary.mock.casDeleteCount(), 1, "primary must receive exactly one `x` frame");
      assert.equal(replica.mock.casDeleteCount(), 0, "replica must never receive an `x` frame");
      assert.equal(replica.mock.lastCommand(), "D", "replica must receive the result as a plain delete");
      assert.ok(!primary.mock.store.has(key));
      assert.ok(!replica.mock.store.has(key));
    } finally {
      await client.close();
      await cluster.close();
    }
  });

  it("never touches the replica on a condition mismatch — nothing was written", async () => {
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
    try {
      // Deltas, not absolute counts: with only 2 nodes, keys below may
      // well share the same primary/replica, so cas(Delete)Count() must
      // be compared against its own before-value per key.
      const key = "cas-mismatch";
      await client.set(key, "original");
      const owners = cluster.ownerOf(key);
      const primaryBefore = owners.primary.mock.casCount();
      const replicaBefore = owners.replica.mock.casCount();

      const staleToken = contentDigest(Buffer.from("not the stored value", "utf8"));
      assert.equal(await client.replace(key, staleToken, "v2"), false);

      assert.equal(owners.primary.mock.casCount(), primaryBefore + 1);
      assert.equal(owners.replica.mock.casCount(), replicaBefore);
      // The replica's copy must be untouched — no set was fanned out for
      // a request nothing was actually written by.
      assert.equal(owners.replica.mock.store.get(key)?.toString("utf8"), "original");
      assert.equal(owners.primary.mock.store.get(key)?.toString("utf8"), "original");
    } finally {
      await client.close();
      await cluster.close();
    }
  });

  it("counts a swallowed replica-write failure when the replica is dead, same counter as set/delete/incr", async () => {
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
    try {
      const key = "cas-dead-replica";
      const { primary, replica } = cluster.ownerOf(key);

      await replica.mock.close();
      await waitFor(() => memberConnectionClosed(client, replica.name), "the client to see the FIN");

      assert.equal(client.stats().replicaWriteFailures, 0);
      // A dead replica must not fail the CAS — the primary already
      // applied it, so its result is what's returned regardless.
      assert.equal(await client.putIfAbsent(key, "v1"), true);
      assert.equal(client.stats().replicaWriteFailures, 1);
      assert.equal(primary.mock.store.get(key)?.toString("utf8"), "v1");
    } finally {
      await client.close();
      await cluster.close().catch(() => {});
    }
  });
});

describe("NanocachedClient touch/getAndTouch against a single node (issue #825)", () => {
  async function withClient(
    run: (client: NanocachedClient, node: MockNode) => Promise<void>,
    nodeOptions: Parameters<typeof startMockNode>[0] = {},
  ): Promise<void> {
    const node = await startMockNode(nodeOptions);
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await run(client, node);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  }

  it("extends, shortens and removes a TTL without touching the value", async () => {
    await withClient(async (client, node) => {
      await client.set("k", "v", 10);
      assert.equal(await client.touch("k", 100), true);
      assert.equal(node.ttlOf("k"), 100);
      assert.equal(await client.touch("k", 5), true);
      assert.equal(node.ttlOf("k"), 5);
      assert.equal(await client.touch("k", null), true);
      assert.equal(node.ttlOf("k"), undefined);
      assert.equal(await client.get("k"), "v");
    });
  });

  it("expires the entry at once with 0", async () => {
    await withClient(async (client) => {
      await client.set("k", "v");
      assert.equal(await client.touch("k", 0), true);
      assert.equal(await client.get("k"), null);
    });
  });

  it("answers false for a missing key and never creates one", async () => {
    await withClient(async (client, node) => {
      assert.equal(await client.touch("nope", 30), false);
      assert.equal(await client.get("nope"), null);
      assert.equal(node.store.size, 0);
    });
  });

  it("never overwrites a later set", async () => {
    await withClient(async (client) => {
      await client.set("k", "v");
      await client.touch("k", 30);
      await client.set("k", "newer");
      await client.touch("k", 60);
      assert.equal(await client.get("k"), "newer");
    });
  });

  it("is scoped to its namespace", async () => {
    await withClient(async (client, node) => {
      const users = client.namespace("users");
      await users.set("k", "v");
      assert.equal(await client.touch("k", 30), false);
      assert.equal(await users.touch("k", 30), true);
      assert.equal(node.ttlOf("k", "users"), 30);
      assert.equal(await users.getAndTouch("k", 5), "v");
      assert.equal(await client.getAndTouch("k", 5), null);
    });
  });

  it("getAndTouch returns the value and sets the TTL; no TTL removes it", async () => {
    await withClient(async (client, node) => {
      await client.set("k", "v");
      assert.equal(await client.getAndTouch("k", 60), "v");
      assert.equal(node.ttlOf("k"), 60);
      assert.deepEqual(await client.getAndTouchBytes("k", null), Buffer.from("v"));
      assert.equal(node.ttlOf("k"), undefined);
      assert.equal(await client.getAndTouch("nope", 60), null);
    });
  });

  it("getAndTouch with 0 returns the value, then the entry is gone", async () => {
    await withClient(async (client) => {
      await client.set("k", "v");
      assert.equal(await client.getAndTouch("k", 0), "v");
      assert.equal(await client.get("k"), null);
    });
  });

  it("getAndTouch decompresses on a compress-enabled client", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: node.port }],
        compress: true,
        compressionThreshold: 16,
      });
      try {
        await client.set("k", "x".repeat(200));
        assert.equal(await client.getAndTouch("k", 30), "x".repeat(200));
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("rejects a negative, fractional or missing TTL before any I/O", async () => {
    await withClient(async (client, node) => {
      for (const bad of [-1, 1.5, NaN, undefined as unknown as number]) {
        await assert.rejects(() => client.touch("k", bad), RangeError, String(bad));
        await assert.rejects(() => client.getAndTouch("k", bad), RangeError, String(bad));
      }
      assert.deepEqual(node.touches(), []);
    });
  });

  it("round-trips over a tagged connection", async () => {
    await withClient(
      async (client) => {
        await client.set("k", "v");
        assert.equal(await client.touch("k", 30), true);
        assert.equal(await client.getAndTouch("k", 60), "v");
        assert.deepEqual(await client.getAndTouchBytes("k", null), Buffer.from("v"));
        assert.equal(await client.touch("nope", 30), false);
      },
      { supportTags: true },
    );
  });

  it("throws ServerTooOldError against a node that predates the command, and keeps working for everything else", async () => {
    await withClient(
      async (client) => {
        await client.set("k", "v");
        await assert.rejects(() => client.touch("k", 30), ServerTooOldError);
        await assert.rejects(() => client.getAndTouch("k", 30), ServerTooOldError);
        assert.equal(await client.get("k"), "v");
      },
      { withoutTouch: true },
    );
  });

  // Issue #939: only the node's `En` is "server too old". The proxy answers
  // a bare `E` (+ tag) when a touch's outcome is unknown.
  for (const tagged of [false, true]) {
    it(`reads a bare E as a lost connection after the send, not as a too-old server (issue #939, ${tagged ? "tagged" : "untagged"})`, async () => {
      await withClient(
        async (client, node) => {
          for (const call of [() => client.touch("k", 0), () => client.getAndTouch("k", 0)]) {
            const before = node.touches().length;
            await assert.rejects(call, (error: unknown) => {
              assert.ok(error instanceof ConnectionLostError, `expected ConnectionLostError, got ${String(error)}`);
              assert.equal(error.requestWasSent, true);
              assert.ok(!(error instanceof ServerTooOldError));
              return true;
            });
            // Not resent: exactly one frame reached the node.
            assert.equal(node.touches().length - before, 1);
          }
        },
        { proxyStyleError: true, supportTags: tagged },
      );
    });
  }

  it("still reports the node's En to a ttl=0 touch as ServerTooOldError (issue #939)", async () => {
    await withClient(
      async (client, node) => {
        await assert.rejects(() => client.touch("k", 0), ServerTooOldError);
        await assert.rejects(() => client.getAndTouch("k", 0), ServerTooOldError);
        assert.equal(node.touches().length, 2);
      },
      { withoutTouch: true },
    );
  });
});

describe("NanocachedClient touch/getAndTouch in a cluster (issue #825)", () => {
  const names = ["5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6", "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47"];

  async function startReplicatedCluster(nodeOptions: Parameters<typeof startMockNode>[0][] = [{}, {}]) {
    const [nodeA, nodeB] = await Promise.all([startMockNode(nodeOptions[0]), startMockNode(nodeOptions[1])]);
    const nodes = [
      { name: names[0], mock: nodeA },
      { name: names[1], mock: nodeB },
    ];
    const discovery = await startMockDiscovery(
      nodes.map(({ name, mock }) => ({ name, address: mock.address })),
      { replication: 2 },
    );

    return {
      nodes,
      discovery,
      ownerOf(key: string) {
        const ring = new HashRing(names);
        const [primary, replica] = ring.owners(Buffer.from(key), 2);
        return {
          primary: nodes.find(({ name }) => name === primary)!,
          replica: nodes.find(({ name }) => name === replica)!,
        };
      },
      close: async () => {
        await Promise.all([discovery.close(), nodeA.close(), nodeB.close()]);
      },
    };
  }

  async function withCluster(
    run: (client: NanocachedClient, cluster: Awaited<ReturnType<typeof startReplicatedCluster>>) => Promise<void>,
    nodeOptions?: Parameters<typeof startMockNode>[0][],
  ): Promise<void> {
    const cluster = await startReplicatedCluster(nodeOptions);
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
    try {
      await run(client, cluster);
    } finally {
      await client.close();
      // A test may have closed a node already (issue #901).
      await cluster.close().catch(() => {});
    }
  }

  it("sends a touch to every owner", async () => {
    await withCluster(async (client, cluster) => {
      await client.set("k", "v", 10);
      assert.equal(await client.touch("k", 77), true);
      for (const node of cluster.nodes) {
        assert.equal(node.mock.ttlOf("k"), 77);
        assert.deepEqual(node.mock.touches(), [{ namespace: "", key: "k", ttl: 77, get: false }]);
      }
    });
  });

  it("asks only the primary for the value; the replica gets the plain touch", async () => {
    await withCluster(async (client, cluster) => {
      const { primary, replica } = cluster.ownerOf("k");
      await client.set("k", "v");
      assert.equal(await client.getAndTouch("k", 40), "v");
      assert.deepEqual(primary.mock.touches(), [{ namespace: "", key: "k", ttl: 40, get: true }]);
      assert.deepEqual(replica.mock.touches(), [{ namespace: "", key: "k", ttl: 40, get: false }]);
      assert.equal(replica.mock.ttlOf("k"), 40);
    });
  });

  it("getAndTouch does not fall back to a replica when the primary misses", async () => {
    await withCluster(async (client, cluster) => {
      const { replica } = cluster.ownerOf("k");
      replica.mock.store.set("k", Buffer.from("v"));
      assert.equal(await client.getAndTouch("k", 40), null);
      assert.equal(replica.mock.ttlOf("k"), 40);
    });
  });

  it("refreshes once after a wrong-node answer and succeeds", async () => {
    await withCluster(async (client, cluster) => {
      const { primary } = cluster.ownerOf("k");
      await client.set("k", "v");
      primary.mock.answerWrongNodeOnce();
      assert.equal(await client.getAndTouch("k", 40), "v");
    });
  });

  it("does not treat a non-connection Node error as a connection loss (issue #1188)", async () => {
    // Regression: isConnectionError accepted any Error with a string
    // `code`, so ERR_INVALID_ARG_TYPE (what Buffer.concat throws for a
    // non-Buffer value passed by a JS caller) made withWrongNodeRetry force
    // a discovery refresh and run the operation a second time.
    await withCluster(async (client, cluster) => {
      const { primary } = cluster.ownerOf("k");
      await client.set("k", "v");
      const connection = (client as any).target.members.get(primary.name).connection;
      const listsBefore = cluster.discovery.listCount();
      const failure = Object.assign(new TypeError("bad argument"), { code: "ERR_INVALID_ARG_TYPE" });
      const set = mock.method(connection, "set", () => Promise.reject(failure));

      await assert.rejects(client.set("k", "v2"), (error: unknown) => error === failure);
      assert.equal(set.mock.callCount(), 1, "the operation must not be retried");
      assert.equal(cluster.discovery.listCount(), listsBefore, "no forced refresh");
    });
  });

  it("still retries a reset connection after a forced refresh (issue #1188)", async () => {
    await withCluster(async (client, cluster) => {
      const { primary } = cluster.ownerOf("k");
      await client.set("k", "v");
      const connection = (client as any).target.members.get(primary.name).connection;
      const listsBefore = cluster.discovery.listCount();
      mock.method(connection, "set", () => Promise.reject(Object.assign(new Error("read ECONNRESET"), { code: "ECONNRESET" })), {
        times: 1,
      });

      await client.set("k", "v2");
      assert.ok(cluster.discovery.listCount() > listsBefore, "a connection error must still force a refresh");
    });
  });

  it("resends a touch whose reply was lost, unlike an incr", async () => {
    await withCluster(async (client, cluster) => {
      const { primary } = cluster.ownerOf("k");
      await client.set("k", "10");
      primary.mock.dropAfterTouchOnce();
      // The primary applied the touch and the reply never arrived;
      // resending it changes nothing, so the client does.
      assert.equal(await client.touch("k", 30), true);
      assert.equal(primary.mock.touches().filter((t) => t.ttl === 30).length, 2);

      primary.mock.dropAfterIncrOnce();
      await assert.rejects(() => client.incr("k", 1), ConnectionLostError);
    });
  });

  it("does not resend an expiring touch whose reply was lost (issue #901)", async () => {
    // A resend of ttl 0 would find the key already expired.
    await withCluster(async (client, cluster) => {
      const { primary } = cluster.ownerOf("k");
      await client.set("k", "payload");
      primary.mock.dropAfterTouchOnce();
      await assert.rejects(() => client.touch("k", 0), ConnectionLostError);
      assert.equal(primary.mock.touches().filter((t) => t.ttl === 0).length, 1);
    });
  });

  it("does not resend an expiring getAndTouch whose reply was lost (issue #901)", async () => {
    await withCluster(async (client, cluster) => {
      const { primary } = cluster.ownerOf("k");
      await client.set("k", "payload");
      primary.mock.dropAfterTouchOnce();
      await assert.rejects(() => client.getAndTouch("k", 0), ConnectionLostError);
      assert.equal(primary.mock.touches().filter((t) => t.ttl === 0).length, 1);
    });
  });

  it("still resends a touch with a null or live TTL whose reply was lost (issue #901)", async () => {
    // Only 0 changes: null removes the TTL, it does not expire the entry.
    await withCluster(async (client, cluster) => {
      const { primary } = cluster.ownerOf("k");
      await client.set("k", "payload");
      for (const ttl of [null, 30]) {
        primary.mock.dropAfterTouchOnce();
        assert.equal(await client.getAndTouch("k", ttl), "payload");
        primary.mock.dropAfterTouchOnce();
        assert.equal(await client.touch("k", ttl), true);
      }
    });
  });

  it("still retries an expiring touch whose request was never sent (issue #901)", async () => {
    await withCluster(async (client, cluster) => {
      const { primary } = cluster.ownerOf("k");
      await client.set("k", "payload");
      primary.mock.answerWrongNodeOnce();
      assert.equal(await client.getAndTouch("k", 0), "payload");
      await client.set("k", "payload");
      primary.mock.answerWrongNodeOnce();
      assert.equal(await client.touch("k", 0), true);
    });
  });

  it("treats a primary that cannot be dialed as never sent for an expiring touch (issue #901)", async () => {
    await withCluster(async (client, cluster) => {
      const { primary } = cluster.ownerOf("k");
      await client.set("k", "payload");
      await primary.mock.close();
      await waitFor(() => memberConnectionClosed(client, primary.name), "the client to see the FIN");
      await assert.rejects(
        () => client.touch("k", 0),
        (error: unknown) => {
          assert.ok(error instanceof ConnectionLostError);
          assert.equal(error.requestWasSent, false);
          return true;
        },
      );
    });
  });

  // Issue #934: a ttl=0 touch goes to the primary alone and to the other
  // owners only once it has answered. A plain `t ... 0` sent to the replica
  // up front would expire its copy, and a primary that then fails or answers
  // `W` is rerouted to exactly that replica, which would answer `N`.
  for (const reroute of ["dead", "wrong-node"] as const) {
    for (const withValue of [false, true]) {
      it(`a ttl=0 ${withValue ? "getAndTouch" : "touch"} to a ${reroute} primary leaves the replica alone until the reroute (issue #934)`, async () => {
        await withCluster(async (client, cluster) => {
          const { primary, replica } = cluster.ownerOf("k");
          await client.set("k", "payload");
          if (reroute === "dead") {
            await primary.mock.close();
            await waitFor(() => memberConnectionClosed(client, primary.name), "the client to see the FIN");
          } else {
            primary.mock.answerWrongNodeOnce();
          }
          // The replica is the only owner left once the client refreshes.
          cluster.discovery.setNodes([{ name: replica.name, address: replica.mock.address }]);
          if (withValue) assert.equal(await client.getAndTouch("k", 0), "payload");
          else assert.equal(await client.touch("k", 0), true);
          // One frame: the rerouted one. The first pass sent it nothing.
          assert.deepEqual(replica.mock.touches(), [{ namespace: "", key: "k", ttl: 0, get: withValue }]);
        });
      });
    }
  }

  // Issue #2052: a primary whose reply was lost after the send may have
  // expired the key, so the replica is sent the touch before the error.
  // Issue #2140: a primary that stays unreachable (dead but still listed by
  // discovery, so the retry's dial is refused too) was never sent it, so
  // the replica is left alone and the error is the not-sent kind: the
  // resend it invites, once discovery has dropped the primary, still finds
  // the value.
  for (const withValue of [false, true]) {
    const method = withValue ? "getAndTouch" : "touch";
    it(`a ttl=0 ${method} whose primary stays unreachable leaves the replica for the resend (issue #2140)`, async () => {
      await withCluster(async (client, cluster) => {
        const { primary, replica } = cluster.ownerOf("k");
        await client.set("k", "payload");
        await primary.mock.close();
        await waitFor(() => memberConnectionClosed(client, primary.name), "the client to see the FIN");
        const call = () => (withValue ? client.getAndTouch("k", 0) : client.touch("k", 0));
        await assert.rejects(call, (error: unknown) => error instanceof ConnectionLostError && error.requestWasSent === false);
        assert.deepEqual(replica.mock.touches(), []);
        assert.equal(replica.mock.store.get("k")?.toString(), "payload");
        cluster.discovery.setNodes([{ name: replica.name, address: replica.mock.address }]);
        // Past the forced-refresh spacing, so the resend's refresh learns
        // the new roster.
        await new Promise((resolve) => setTimeout(resolve, 250));
        assert.equal(await call(), withValue ? "payload" : true);
        assert.deepEqual(replica.mock.touches(), [{ namespace: "", key: "k", ttl: 0, get: withValue }]);
        assert.equal(replica.mock.store.has("k"), false);
      });
    });

    it(`a ttl=0 ${method} whose reply was lost expires the replica before it throws (issue #2052)`, async () => {
      await withCluster(async (client, cluster) => {
        const { primary, replica } = cluster.ownerOf("k");
        await client.set("k", "payload");
        primary.mock.dropAfterTouchOnce();
        await assert.rejects(
          () => (withValue ? client.getAndTouch("k", 0) : client.touch("k", 0)),
          (error: unknown) => error instanceof ConnectionLostError && error.requestWasSent !== false,
        );
        assert.deepEqual(replica.mock.touches(), [{ namespace: "", key: "k", ttl: 0, get: false }]);
        assert.equal(replica.mock.store.has("k"), false);
      });
    });
  }

  it("a ttl=0 touch whose primary answers W twice leaves the replica alone (issue #2052)", async () => {
    await withCluster(async (client, cluster) => {
      const { primary, replica } = cluster.ownerOf("k");
      await client.set("k", "payload");
      primary.mock.answerWrongNodeOnce();
      primary.mock.answerWrongNodeOnce();
      await assert.rejects(() => client.touch("k", 0), WrongNodeError);
      assert.deepEqual(replica.mock.touches(), []);
      assert.equal(replica.mock.store.has("k"), true);
    });
  });

  it("a ttl=0 touch reaches the replica only after the primary answered (issue #934)", async () => {
    await withCluster(async (client, cluster) => {
      const { primary, replica } = cluster.ownerOf("k");
      await client.set("k", "payload");
      primary.mock.setTouchReplyDelay(300);
      const call = client.getAndTouch("k", 0);
      await waitFor(() => primary.mock.touches().length === 1, "the primary to see the touch");
      await new Promise((resolve) => setTimeout(resolve, 100));
      assert.deepEqual(replica.mock.touches(), [], "the replica was touched before the primary answered");
      assert.equal(await call, "payload");
      assert.deepEqual(replica.mock.touches(), [{ namespace: "", key: "k", ttl: 0, get: false }]);
      assert.equal(replica.mock.store.has("k"), false);
    });
  });

  it("a ttl=0 touch still reaches the replica after a primary N (issue #934)", async () => {
    await withCluster(async (client, cluster) => {
      const { replica } = cluster.ownerOf("k");
      replica.mock.store.set("k", Buffer.from("v"));
      assert.equal(await client.touch("k", 0), false);
      assert.equal(replica.mock.store.has("k"), false);
    });
  });

  // A delete sent to the replicas up front would have removed the copy a
  // primary that fails or answers `W` is rerouted to: `false` for a key
  // that existed. The replicas get it only once the primary has answered.
  for (const reroute of ["dead", "wrong-node"] as const) {
    it(`a delete to a ${reroute} primary leaves the replica alone until the reroute`, async () => {
      await withCluster(async (client, cluster) => {
        const { primary, replica } = cluster.ownerOf("k");
        await client.set("k", "payload");
        if (reroute === "dead") {
          await primary.mock.close();
          await waitFor(() => memberConnectionClosed(client, primary.name), "the client to see the FIN");
        } else {
          primary.mock.answerWrongNodeOnce();
        }
        cluster.discovery.setNodes([{ name: replica.name, address: replica.mock.address }]);
        assert.equal(await client.delete("k"), true);
        assert.equal(replica.mock.deleteCount(), 1);
        assert.equal(replica.mock.store.has("k"), false);
      });
    });
  }

  it("a delete reaches the replica only after the primary answered", async () => {
    await withCluster(async (client, cluster) => {
      const { primary, replica } = cluster.ownerOf("k");
      await client.set("k", "payload");
      primary.mock.setDeleteReplyDelay(300);
      const call = client.delete("k");
      await waitFor(() => primary.mock.deleteCount() === 1, "the primary to see the delete");
      // Real sockets: an absence has no event to await, so give a replica
      // leg the time to arrive (as the ttl=0 touch test above does).
      await new Promise((resolve) => setTimeout(resolve, 100));
      assert.equal(replica.mock.deleteCount(), 0, "the replica was sent the delete before the primary answered");
      assert.equal(await call, true);
      assert.equal(replica.mock.deleteCount(), 1);
      assert.equal(replica.mock.store.has("k"), false);
    });
  });

  it("a delete whose primary stays unreachable still deletes the replica before it throws", async () => {
    // The primary is dead but discovery still lists it, so the retry after
    // the forced refresh routes to it again and fails. The replica is sent
    // the delete before the error is thrown, so a read falling back to it
    // no longer returns the deleted value.
    await withCluster(async (client, cluster) => {
      const { primary, replica } = cluster.ownerOf("k");
      await client.set("k", "payload");
      await primary.mock.close();
      await waitFor(() => memberConnectionClosed(client, primary.name), "the client to see the FIN");
      await assert.rejects(() => client.delete("k"), ConnectionLostError);
      assert.equal(replica.mock.deleteCount(), 1);
      assert.equal(replica.mock.store.has("k"), false);
      assert.equal(await client.get("k"), null);
    });
  });

  it("a touch with a live or removed TTL still fans out to every owner at once (issue #934)", async () => {
    await withCluster(async (client, cluster) => {
      const { primary, replica } = cluster.ownerOf("k");
      await client.set("k", "payload", 10);
      primary.mock.setTouchReplyDelay(300);
      let seen = 0;
      for (const ttl of [30, null]) {
        const call = client.touch("k", ttl);
        seen++;
        await waitFor(() => replica.mock.touches().length === seen, "the replica to see the touch before the primary answers");
        assert.equal(await call, true);
      }
    });
  });

  it("a replica that predates the command does not fail the primary's answer", async () => {
    const [, replicaName] = new HashRing(names).owners(Buffer.from("k"), 2);
    const options = names.map((name) => (name === replicaName ? { withoutTouch: true } : {}));
    await withCluster(async (client) => {
      await client.set("k", "v");
      assert.equal(await client.touch("k", 30), true);
      assert.equal(client.stats().replicaWriteFailures, 1);
    }, options);
  });
});

describe("NanocachedClient touchMany/getManyAndTouch against a single node (issue #871)", () => {
  async function withClient(
    run: (client: NanocachedClient, node: MockNode) => Promise<void>,
    nodeOptions: Parameters<typeof startMockNode>[0] = {},
    clientOptions: { compress?: boolean; compressionThreshold?: number } = {},
  ): Promise<void> {
    const node = await startMockNode(nodeOptions);
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }], ...clientOptions });
      try {
        await run(client, node);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  }

  it("reads a bare E to a ttl=0 batch touch as a lost connection after the send (issue #939)", async () => {
    await withClient(
      async (client, node) => {
        for (const call of [() => client.touchMany(["a", "b"], 0), () => client.getManyAndTouch(["a", "b"], 0)]) {
          const before = node.multiTouchFrames().length;
          await assert.rejects(call, (error: unknown) => {
            assert.ok(error instanceof ConnectionLostError, `expected ConnectionLostError, got ${String(error)}`);
            assert.ok(!(error instanceof ServerTooOldError));
            return true;
          });
          assert.equal(node.multiTouchFrames().length - before, 1);
        }
      },
      { proxyStyleError: true },
    );
  });

  it("touchMany replaces every TTL and reports which keys existed", async () => {
    await withClient(async (client, node) => {
      await client.setMany({ a: "1", b: "2" }, 10);
      assert.deepEqual(
        await client.touchMany(["a", "missing", "b"], 100),
        new Map([
          ["a", true],
          ["missing", false],
          ["b", true],
        ]),
      );
      assert.equal(node.ttlOf("a"), 100);
      assert.equal(node.ttlOf("b"), 100);
      // A touch never creates a key.
      assert.equal(node.store.has("missing"), false);
      // One plain frame for the whole batch.
      assert.deepEqual(node.multiTouchFrames(), [{ namespace: "", keys: ["a", "missing", "b"], ttl: 100, get: false }]);
      assert.deepEqual(node.touches(), []);
    });
  });

  it("touchMany with null removes the TTL and 0 expires the keys at once", async () => {
    await withClient(async (client, node) => {
      await client.setMany({ a: "1", b: "2" }, 10);
      await client.touchMany(["a", "b"], null);
      assert.equal(node.ttlOf("a"), undefined);
      assert.equal(node.multiTouchFrames()[0].ttl, null);
      assert.deepEqual(
        await client.touchMany(["a", "b"], 0),
        new Map([
          ["a", true],
          ["b", true],
        ]),
      );
      assert.deepEqual(await client.getMany(["a", "b"]), new Map());
    });
  });

  it("touchMany never changes the values", async () => {
    await withClient(async (client) => {
      await client.setMany({ a: "1", b: "2" });
      await client.touchMany(["a", "b"], 30);
      assert.deepEqual(
        await client.getMany(["a", "b"]),
        new Map([
          ["a", "1"],
          ["b", "2"],
        ]),
      );
    });
  });

  it("getManyAndTouch returns the hits and sets the TTL", async () => {
    await withClient(async (client, node) => {
      await client.setMany({ a: "1", b: "2" }, 10);
      assert.deepEqual(
        await client.getManyAndTouch(["a", "missing", "b"], 60),
        new Map([
          ["a", "1"],
          ["b", "2"],
        ]),
      );
      assert.equal(node.ttlOf("a"), 60);
      assert.equal(node.ttlOf("b"), 60);
      assert.deepEqual(node.multiTouchFrames(), [{ namespace: "", keys: ["a", "missing", "b"], ttl: 60, get: true }]);
      assert.deepEqual(
        await client.getManyAndTouchBytes(["a", "b"], null),
        new Map([
          ["a", Buffer.from("1")],
          ["b", Buffer.from("2")],
        ]),
      );
      assert.equal(node.ttlOf("a"), undefined);
      assert.deepEqual(await client.getManyAndTouch(["missing"], 5), new Map());
    });
  });

  it("getManyAndTouch with 0 returns the values then expires them", async () => {
    await withClient(async (client) => {
      await client.setMany({ a: "1", b: "2" });
      assert.deepEqual(
        await client.getManyAndTouch(["a", "b"], 0),
        new Map([
          ["a", "1"],
          ["b", "2"],
        ]),
      );
      assert.deepEqual(await client.getMany(["a", "b"]), new Map());
    });
  });

  it("a key given twice is touched once", async () => {
    await withClient(async (client, node) => {
      await client.set("a", "1");
      assert.deepEqual(await client.touchMany(["a", "a", "a"], 30), new Map([["a", true]]));
      assert.deepEqual(await client.getManyAndTouch(["a", "a"], 30), new Map([["a", "1"]]));
      assert.deepEqual(
        node.multiTouchFrames().map((frame) => frame.keys),
        [["a"], ["a"]],
      );
    });
  });

  it("is scoped to its namespace", async () => {
    await withClient(async (client, node) => {
      const users = client.namespace("users");
      await users.setMany({ a: "1", b: "2" });
      assert.deepEqual(await client.touchMany(["a"], 30), new Map([["a", false]]));
      assert.deepEqual(
        await users.touchMany(["a", "b"], 30),
        new Map([
          ["a", true],
          ["b", true],
        ]),
      );
      assert.deepEqual(
        await users.getManyAndTouch(["a", "b"], 40),
        new Map([
          ["a", "1"],
          ["b", "2"],
        ]),
      );
      assert.deepEqual(await users.getManyAndTouchBytes(["a"], 40), new Map([["a", Buffer.from("1")]]));
      assert.equal(node.ttlOf("a", "users"), 40);
      assert.deepEqual(new Set(node.multiTouchFrames().map((frame) => frame.namespace)), new Set(["", "users"]));
    });
  });

  it("getManyAndTouch decompresses on a compress-enabled client", async () => {
    await withClient(
      async (client) => {
        await client.setMany({ a: "x".repeat(200), b: "short" });
        assert.deepEqual(
          await client.getManyAndTouch(["a", "b"], 30),
          new Map([
            ["a", "x".repeat(200)],
            ["b", "short"],
          ]),
        );
        // A plain touch never reads a value, so compression is moot.
        assert.deepEqual(
          await client.touchMany(["a", "b"], 30),
          new Map([
            ["a", true],
            ["b", true],
          ]),
        );
      },
      {},
      { compress: true, compressionThreshold: 16 },
    );
  });

  it("splits a large batch into sub-frames and reassembles it", async () => {
    await withClient(async (client, node) => {
      const values: Record<string, string> = {};
      for (let i = 0; i < MAX_BATCH_KEYS * 2 + 5; i++) values[`k${i}`] = `v${i}`;
      await client.setMany(values);
      assert.deepEqual(await client.getManyAndTouch(Object.keys(values), 30), new Map(Object.entries(values)));
      assert.deepEqual(
        node.multiTouchFrames().map((frame) => frame.keys.length),
        [MAX_BATCH_KEYS, MAX_BATCH_KEYS, 5],
      );
      const result = await client.touchMany([...Object.keys(values), "missing"], 30);
      assert.equal(result.size, Object.keys(values).length + 1);
      assert.equal(result.get("missing"), false);
      assert.equal(node.multiTouchFrames().length, 6);
    });
  });

  it("rejects empty keys and a bad TTL before any I/O", async () => {
    await withClient(async (client, node) => {
      const calls: Array<(keys: string[], ttl: number) => Promise<unknown>> = [
        (keys, ttl) => client.touchMany(keys, ttl),
        (keys, ttl) => client.getManyAndTouch(keys, ttl),
        (keys, ttl) => client.getManyAndTouchBytes(keys, ttl),
      ];
      for (const call of calls) {
        await assert.rejects(() => call([], 30), RangeError);
        for (const bad of [-1, 1.5, undefined as unknown as number, "5" as unknown as number]) {
          await assert.rejects(() => call(["k"], bad), RangeError, String(bad));
        }
      }
      await assert.rejects(() => client.namespace("users").touchMany([], 30), RangeError);
      await assert.rejects(() => client.touchMany([""], 30), RangeError);
      assert.deepEqual(node.multiTouchFrames(), []);
    });
  });

  it("round-trips over a tagged connection", async () => {
    await withClient(
      async (client, node) => {
        await client.setMany({ a: "1", b: "2" });
        assert.deepEqual(
          await client.touchMany(["a", "nope"], 30),
          new Map([
            ["a", true],
            ["nope", false],
          ]),
        );
        assert.deepEqual(
          await client.getManyAndTouch(["a", "b", "nope"], 60),
          new Map([
            ["a", "1"],
            ["b", "2"],
          ]),
        );
        assert.deepEqual(node.multiTouchFrames().at(-1), { namespace: "", keys: ["a", "b", "nope"], ttl: 60, get: true });
      },
      { supportTags: true },
    );
  });

  it("a node that predates y throws ServerTooOldError naming it", async () => {
    for (const options of [{ withoutMultiTouch: true }, { withoutTouch: true }]) {
      await withClient(async (client) => {
        await client.setMany({ a: "1" });
        await assert.rejects(
          () => client.touchMany(["a"], 30),
          (error: unknown) => {
            assert.ok(error instanceof ServerTooOldError);
            assert.equal(error.command, "y");
            assert.match(error.message, /\(y\)/);
            return true;
          },
        );
        await assert.rejects(() => client.getManyAndTouch(["a"], 30), ServerTooOldError);
        // Other commands are untouched: the client redials and works.
        assert.equal(await client.get("a"), "1");
      }, options);
    }
  });

  it("a single touch still names its own command when too old", async () => {
    await withClient(
      async (client) => {
        await assert.rejects(
          () => client.touch("k", 30),
          (error: unknown) => {
            assert.ok(error instanceof ServerTooOldError);
            assert.equal(error.command, "t");
            assert.match(error.message, /\(t\)/);
            return true;
          },
        );
      },
      { withoutTouch: true },
    );
  });

  it("an En is not attributed to a touch pipelined behind the rejected y (issue #1876)", async () => {
    await withClient(
      async (client) => {
        await client.set("k2", "v");
        // Both written to the one connection before the node answers: the
        // node answers `En` to the `y` and closes without reading the `t`.
        // A single-node client does not redial a lost request (a cluster
        // client's withWrongNodeRetry does), so the `t` surfaces as a
        // never-sent ConnectionLostError — not as the node's rejection.
        const [many, single] = await Promise.allSettled([client.touchMany(["k1"], 60), client.touch("k2", 60)]);
        assert.equal(many.status, "rejected");
        assert.ok(many.reason instanceof ServerTooOldError);
        assert.equal(many.reason.command, "y");
        assert.equal(single.status, "rejected");
        assert.ok(!(single.reason instanceof ServerTooOldError), `touch blamed for the y's En: ${single.reason}`);
        assert.ok(single.reason instanceof ConnectionLostError);
        assert.equal(single.reason.requestWasSent, false);
        // The node knows `t`: the next touch redials and succeeds.
        assert.equal(await client.touch("k2", 60), true);
      },
      { withoutMultiTouch: true },
    );
  });

  it("a connection lost on a later chunk keeps the earlier chunks' hits for a get only", async () => {
    await withClient(async (client, node) => {
      const values: Record<string, string> = {};
      for (let i = 0; i < MAX_BATCH_KEYS + 1; i++) values[`k${i}`] = `v${i}`;
      await client.setMany(values);
      const keys = Object.keys(values);

      node.failMultiTouchAfter(1);
      await assert.rejects(
        () => client.getManyAndTouch(keys, 30),
        (error: unknown) => {
          assert.ok(error instanceof PartialConnectionLostError);
          const partial = error.partialValues as Map<string, string>;
          assert.deepEqual([...partial.keys()], keys.slice(0, MAX_BATCH_KEYS));
          return true;
        },
      );

      node.failMultiTouchAfter(1);
      await assert.rejects(
        () => client.touchMany(keys, 30),
        (error: unknown) => {
          assert.ok(error instanceof ConnectionLostError);
          assert.ok(!(error instanceof PartialConnectionLostError));
          return true;
        },
      );
      // The connection was poisoned, not left desynced.
      assert.equal((await client.getManyAndTouch(keys, 30)).size, keys.length);
    });
  });

  it("a per-key wrong-node in single-node mode throws", async () => {
    await withClient(async (client, node) => {
      await client.setMany({ a: "1", b: "2" });
      node.answerMultiWrongNodeTimes("a", 2);
      await assert.rejects(
        () => client.touchMany(["a", "b"], 30),
        (error: unknown) => {
          assert.ok(error instanceof WrongNodeError);
          assert.ok(!(error instanceof PartialWrongNodeError));
          return true;
        },
      );
      await assert.rejects(
        () => client.getManyAndTouch(["a", "b"], 30),
        (error: unknown) => {
          assert.ok(error instanceof PartialWrongNodeError);
          assert.deepEqual(error.partialValues, new Map([["b", "2"]]));
          return true;
        },
      );
    });
  });

  it("a reply with the wrong number of entries is a desync", async () => {
    // The same count check multiGet/multiSet make (issue #181): a short
    // roster would otherwise shift every later key's answer onto another key.
    await withClient(async (client, node) => {
      await client.setMany({ a: "1", b: "2" });
      const calls: Array<(keys: string[], ttl: number) => Promise<unknown>> = [
        (keys, ttl) => client.touchMany(keys, ttl),
        (keys, ttl) => client.getManyAndTouch(keys, ttl),
      ];
      for (const call of calls) {
        node.answerMultiTouchBadCountOnce(1);
        await assert.rejects(
          () => call(["a", "b"], 30),
          (error: unknown) => {
            assert.ok(error instanceof ConnectionLostError);
            assert.match((error as Error).message, /roster length 1 does not match request key count 2/);
            return true;
          },
        );
      }
      // The connection was poisoned, not left desynced.
      assert.deepEqual(
        await client.touchMany(["a", "b"], 30),
        new Map([
          ["a", true],
          ["b", true],
        ]),
      );
    });
  });

  it("getManyAndTouch with 0 leaves out a hit that cannot be decoded and returns the rest (issue #1944)", async () => {
    const node = await startMockNode();
    const addresses = [{ host: "127.0.0.1", port: node.port }];
    const plain = await NanocachedClient.connect({ addresses });
    const compressed = await NanocachedClient.connect({ addresses, compress: true });
    try {
      // An empty value has no marker byte, so a compress client cannot decode it.
      await compressed.setMany({ b: "x", c: "y" });
      await plain.set("a", Buffer.alloc(0));
      assert.deepEqual(
        await compressed.getManyAndTouchBytes(["a", "b", "c"], 0),
        new Map([
          ["b", Buffer.from("x")],
          ["c", Buffer.from("y")],
        ]),
      );
      await compressed.setMany({ b: "x", c: "y" });
      await plain.set("a", Buffer.alloc(0));
      assert.deepEqual(
        await compressed.getManyAndTouch(["a", "b", "c"], 0),
        new Map([
          ["b", "x"],
          ["c", "y"],
        ]),
      );
      await plain.setMany({ b: "x", c: "y" });
      await plain.set("a", Buffer.from([0xff, 0xfe]));
      assert.deepEqual(
        await plain.getManyAndTouch(["a", "b", "c"], 0),
        new Map([
          ["b", "x"],
          ["c", "y"],
        ]),
      );
      // Any other TTL keeps getMany's strict decoding.
      await compressed.set("b", "x");
      await plain.set("a", Buffer.alloc(0));
      await assert.rejects(() => compressed.getManyAndTouchBytes(["a", "b"], 30), DecompressionError);
      await plain.set("a", Buffer.from([0xff, 0xfe]));
      await assert.rejects(() => plain.getManyAndTouch(["a"], 30), TypeError);
    } finally {
      await plain.close();
      await compressed.close();
      await node.close();
    }
  });
});

describe("NanocachedClient touchMany/getManyAndTouch in a cluster (issue #871)", () => {
  const names = ["5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6", "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47"];

  async function startCluster(nodeOptions: Parameters<typeof startMockNode>[0][] = [{}, {}], replication = 2) {
    const [nodeA, nodeB] = await Promise.all([startMockNode(nodeOptions[0]), startMockNode(nodeOptions[1])]);
    const nodes = [
      { name: names[0], mock: nodeA },
      { name: names[1], mock: nodeB },
    ];
    const discovery = await startMockDiscovery(
      nodes.map(({ name, mock }) => ({ name, address: mock.address })),
      { replication },
    );
    return {
      nodes,
      discovery,
      owners(key: string) {
        return new HashRing(names).owners(Buffer.from(key), replication);
      },
      close: async () => {
        await Promise.all([discovery.close(), nodeA.close(), nodeB.close()]);
      },
    };
  }

  async function withCluster(
    run: (client: NanocachedClient, cluster: Awaited<ReturnType<typeof startCluster>>) => Promise<void>,
    nodeOptions?: Parameters<typeof startMockNode>[0][],
    replication = 2,
    clientOptions: { fireAndForgetReplicas?: boolean } = {},
  ): Promise<void> {
    const cluster = await startCluster(nodeOptions, replication);
    const client = await NanocachedClient.connect({
      addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }],
      ...clientOptions,
    });
    try {
      await run(client, cluster);
    } finally {
      await client.close();
      await cluster.close().catch(() => {});
    }
  }

  function keysWithPrimary(
    cluster: Awaited<ReturnType<typeof startCluster>>,
    name: string,
    count: number,
    prefix = "mt",
  ): string[] {
    const keys: string[] = [];
    for (let i = 0; keys.length < count; i++) {
      const key = `${prefix}-${i}`;
      if (cluster.owners(key)[0] === name) keys.push(key);
    }
    return keys;
  }

  const sorted = (items: string[]) => [...items].sort();

  it("a batch touch reaches every owner with one frame per node", async () => {
    await withCluster(async (client, cluster) => {
      const keys = Array.from({ length: 20 }, (_, i) => `k${i}`);
      await client.setMany(Object.fromEntries(keys.map((key) => [key, "v"])), 10);
      const result = await client.touchMany([...keys, "nope"], 77);
      assert.equal(result.get("nope"), false);
      assert.equal([...result.values()].filter(Boolean).length, 20);
      for (const node of cluster.nodes) {
        // R=2 over two nodes: both hold every key, and each got a single
        // plain frame for all of them.
        const frames = node.mock.multiTouchFrames();
        assert.equal(frames.length, 1);
        assert.equal(frames[0].get, false);
        assert.equal(frames[0].keys.length, 21);
        for (const key of keys) assert.equal(node.mock.ttlOf(key), 77);
      }
    });
  });

  it("only a key's primary is asked for the value, in two frames per node", async () => {
    await withCluster(async (client, cluster) => {
      const keys = Array.from({ length: 24 }, (_, i) => `k${i}`);
      const primaryOf = new Map(keys.map((key) => [key, cluster.owners(key)[0]]));
      assert.equal(new Set(primaryOf.values()).size, 2, "the keys must give both nodes primaries");
      const values = Object.fromEntries(keys.map((key) => [key, `v-${key}`]));
      await client.setMany(values);
      assert.deepEqual(await client.getManyAndTouch(keys, 40), new Map(Object.entries(values)));
      for (const node of cluster.nodes) {
        // Each node is primary for some keys and replica for the others, so
        // it gets the G frame for the first and the plain frame for the second.
        const frames = node.mock.multiTouchFrames();
        assert.equal(frames.length, 2);
        const withG = frames.find((frame) => frame.get)!;
        const plain = frames.find((frame) => !frame.get)!;
        assert.deepEqual(sorted(withG.keys), sorted(keys.filter((key) => primaryOf.get(key) === node.name)));
        assert.deepEqual(sorted(plain.keys), sorted(keys.filter((key) => primaryOf.get(key) !== node.name)));
        for (const key of keys) assert.equal(node.mock.ttlOf(key), 40);
      }
    });
  });

  it("getManyAndTouch does not fall back to a replica on a miss", async () => {
    await withCluster(async (client, cluster) => {
      const [, replicaName] = cluster.owners("k");
      const replica = cluster.nodes.find((node) => node.name === replicaName)!;
      replica.mock.store.set("k", Buffer.from("v"));
      assert.deepEqual(await client.getManyAndTouch(["k"], 40), new Map());
      assert.deepEqual(await client.touchMany(["k"], 40), new Map([["k", false]]));
      assert.equal(replica.mock.ttlOf("k"), 40);
    });
  });

  it("a wrong-node answer for a key refreshes once and succeeds", async () => {
    await withCluster(async (client, cluster) => {
      const keys = Array.from({ length: 12 }, (_, i) => `k${i}`);
      const values = Object.fromEntries(keys.map((key) => [key, `v-${key}`]));
      await client.setMany(values);
      const owner = cluster.nodes.find((node) => node.name === cluster.owners(keys[0])[0])!;
      owner.mock.answerMultiWrongNodeTimes(keys[0], 1);
      assert.deepEqual(await client.getManyAndTouch(keys, 40), new Map(Object.entries(values)));
      owner.mock.answerMultiWrongNodeTimes(keys[0], 1);
      const touched = await client.touchMany(keys, 41);
      assert.equal([...touched.values()].every(Boolean), true);
    });
  });

  it("a persisting wrong-node throws", async () => {
    await withCluster(async (client, cluster) => {
      const key = "some-key";
      await client.setMany({ [key]: "v", "other-key": "v2" });
      const owner = cluster.nodes.find((node) => node.name === cluster.owners(key)[0])!;
      owner.mock.answerMultiWrongNodeTimes(key, 10);
      await assert.rejects(
        () => client.getManyAndTouch([key, "other-key"], 30),
        (error: unknown) => {
          assert.ok(error instanceof PartialWrongNodeError);
          assert.deepEqual(error.partialValues, new Map([["other-key", "v2"]]));
          return true;
        },
      );
      owner.mock.answerMultiWrongNodeTimes(key, 10);
      await assert.rejects(
        () => client.touchMany([key, "other-key"], 30),
        (error: unknown) => {
          assert.ok(error instanceof WrongNodeError);
          assert.ok(!(error instanceof PartialWrongNodeError));
          return true;
        },
      );
    });
  });

  it("a batch whose reply was lost is resent whole", async () => {
    await withCluster(async (client, cluster) => {
      const keys = keysWithPrimary(cluster, names[0], 4);
      const primary = cluster.nodes[0].mock;
      const values = Object.fromEntries(keys.map((key) => [key, `v-${key}`]));
      await client.setMany(values);
      primary.dropAfterTouchOnce();
      // The primary applied the touch and the reply never arrived;
      // resending it changes nothing, so the client does.
      assert.deepEqual(await client.getManyAndTouch(keys, 30), new Map(Object.entries(values)));
      assert.equal(primary.multiTouchFrames().filter((frame) => frame.get).length, 2);
    });
  });

  // Issue #934: a ttl=0 batch sends primary legs only, then one plain
  // fan-out to the replicas for the keys a primary answered.
  for (const withValue of [false, true]) {
    it(`an expiring ${withValue ? "getManyAndTouch" : "touchMany"} to a dead primary leaves the replica alone until the reroute (issue #934)`, async () => {
      await withCluster(async (client, cluster) => {
        const deadKeys = keysWithPrimary(cluster, names[0], 3, "dead");
        const liveKeys = keysWithPrimary(cluster, names[1], 3, "live");
        const keys = [...deadKeys, ...liveKeys];
        const values = Object.fromEntries(keys.map((key) => [key, `v-${key}`]));
        await client.setMany(values);
        await cluster.nodes[0].mock.close();
        await waitFor(() => memberConnectionClosed(client, names[0]), "the client to see the FIN");
        cluster.discovery.setNodes([{ name: names[1], address: cluster.nodes[1].mock.address }]);
        if (withValue) assert.deepEqual(await client.getManyAndTouch(keys, 0), new Map(Object.entries(values)));
        else assert.deepEqual(await client.touchMany(keys, 0), new Map(keys.map((key) => [key, true])));
        // Every frame the survivor saw asked it as the primary.
        const frames = cluster.nodes[1].mock.multiTouchFrames();
        assert.equal(frames.length, 2);
        assert.ok(frames.every((frame) => frame.get === withValue));
        assert.deepEqual(sorted(frames.flatMap((frame) => frame.keys)), sorted(keys));
      });
    });
  }

  // Issue #2052: keys whose primary's reply was lost after the send got no
  // replica leg, so a read falling back to a replica returned the values
  // the primary may have expired. Their other owners are now sent the
  // touch before the error is thrown. Issue #2140: keys whose primary
  // stayed unreachable were never sent, so they get no replica leg and the
  // resend after discovery dropped the primary still finds every value.
  for (const withValue of [false, true]) {
    const method = withValue ? "getManyAndTouch" : "touchMany";
    it(`an expiring ${method} whose primary stays unreachable leaves the replica for the resend (issue #2140)`, async () => {
      await withCluster(async (client, cluster) => {
        const deadKeys = keysWithPrimary(cluster, names[0], 3, "dead");
        await client.setMany(Object.fromEntries(deadKeys.map((key) => [key, `v-${key}`])));
        await cluster.nodes[0].mock.close();
        await waitFor(() => memberConnectionClosed(client, names[0]), "the client to see the FIN");
        const call = () => (withValue ? client.getManyAndTouch(deadKeys, 0) : client.touchMany(deadKeys, 0));
        await assert.rejects(call, (error: unknown) => error instanceof ConnectionLostError && error.requestWasSent === false);
        assert.deepEqual(cluster.nodes[1].mock.multiTouchFrames(), []);
        for (const key of deadKeys) assert.equal(cluster.nodes[1].mock.store.has(key), true);
        cluster.discovery.setNodes([{ name: names[1], address: cluster.nodes[1].mock.address }]);
        // Past the forced-refresh spacing, so the resend's refresh learns
        // the new roster.
        await new Promise((resolve) => setTimeout(resolve, 250));
        const expected = withValue
          ? new Map(deadKeys.map((key) => [key, `v-${key}`]))
          : new Map(deadKeys.map((key) => [key, true]));
        assert.deepEqual(await call(), expected);
        for (const key of deadKeys) assert.equal(cluster.nodes[1].mock.store.has(key), false);
      });
    });

    it(`an expiring ${method} expires the other owners only of the keys whose primary reply was lost (issue #2140)`, async () => {
      await withCluster(async (client, cluster) => {
        // names[0] is dead but listed (its keys never leave); names[1]
        // applies its keys' touch and drops the connection (sent and lost).
        const deadKeys = keysWithPrimary(cluster, names[0], 3, "dead");
        const lostKeys = keysWithPrimary(cluster, names[1], 3, "lost");
        const keys = [...deadKeys, ...lostKeys];
        await client.setMany(Object.fromEntries(keys.map((key) => [key, "v"])));
        await cluster.nodes[0].mock.close();
        await waitFor(() => memberConnectionClosed(client, names[0]), "the client to see the FIN");
        cluster.nodes[1].mock.dropAfterTouchOnce();
        await assert.rejects(
          () => (withValue ? client.getManyAndTouch(keys, 0) : client.touchMany(keys, 0)),
          // A lost key may have been applied, so the error says so.
          (error: unknown) => error instanceof ConnectionLostError && error.requestWasSent === true,
        );
        // names[1] saw only its own primary frame: no replica leg for the
        // dead keys, which it still holds.
        const frames = cluster.nodes[1].mock.multiTouchFrames();
        assert.equal(frames.length, 1);
        assert.deepEqual(sorted(frames[0].keys), sorted(lostKeys));
        for (const key of deadKeys) assert.equal(cluster.nodes[1].mock.store.has(key), true);
        // The lost keys' other owner is the dead node: that leg was tried,
        // failed and counted.
        assert.ok(client.stats().replicaWriteFailures >= 1);
      });
    });

    for (const fireAndForgetReplicas of [false, true]) {
      it(`an expiring ${method} whose reply was lost expires the replicas before it throws${fireAndForgetReplicas ? ", even with fireAndForgetReplicas" : ""} (issue #2052)`, async () => {
        await withCluster(
          async (client, cluster) => {
            const keys = keysWithPrimary(cluster, names[0], 3, "lost");
            await client.setMany(Object.fromEntries(keys.map((key) => [key, "v"])));
            cluster.nodes[0].mock.dropAfterTouchOnce();
            await assert.rejects(
              () => (withValue ? client.getManyAndTouch(keys, 0) : client.touchMany(keys, 0)),
              (error: unknown) => error instanceof ConnectionLostError && error.requestWasSent === true,
            );
            const frames = cluster.nodes[1].mock.multiTouchFrames();
            assert.equal(frames.length, 1, "the replica got its frame before the error");
            assert.equal(frames[0].ttl, 0);
            assert.deepEqual(sorted(frames[0].keys), sorted(keys));
            for (const key of keys) assert.equal(cluster.nodes[1].mock.store.has(key), false);
          },
          undefined,
          2,
          { fireAndForgetReplicas },
        );
      });
    }
  }

  it("an expiring batch whose primary answers W on both passes leaves the replica alone (issue #2052)", async () => {
    await withCluster(async (client, cluster) => {
      const [primaryName, replicaName] = cluster.owners("k");
      const primary = cluster.nodes.find((node) => node.name === primaryName)!;
      const replica = cluster.nodes.find((node) => node.name === replicaName)!;
      await client.set("k", "v");
      primary.mock.answerMultiWrongNodeTimes("k", 2);
      await assert.rejects(() => client.touchMany(["k"], 0), WrongNodeError);
      assert.deepEqual(replica.mock.multiTouchFrames(), []);
      assert.equal(replica.mock.store.has("k"), true);
    });
  });

  it("an expiring batch reaches the replicas only after the primaries answered (issue #934)", async () => {
    await withCluster(async (client, cluster) => {
      const keys = keysWithPrimary(cluster, names[0], 4, "order");
      await client.setMany(Object.fromEntries(keys.map((key) => [key, `v-${key}`])));
      const [primary, replica] = [cluster.nodes[0].mock, cluster.nodes[1].mock];
      primary.setTouchReplyDelay(300);
      const call = client.touchMany(keys, 0);
      await waitFor(() => primary.multiTouchFrames().length === 1, "the primary to see the frame");
      await new Promise((resolve) => setTimeout(resolve, 100));
      assert.deepEqual(replica.multiTouchFrames(), [], "the replica was touched before the primary answered");
      assert.deepEqual(await call, new Map(keys.map((key) => [key, true])));
      const frames = replica.multiTouchFrames();
      assert.equal(frames.length, 1);
      assert.equal(frames[0].get, false);
      assert.equal(frames[0].ttl, 0);
      assert.deepEqual(sorted(frames[0].keys), sorted(keys));
      for (const key of keys) assert.equal(replica.store.has(key), false);
    });
  });

  it("an expiring batch still reaches the replica for a key the primary answered N (issue #934)", async () => {
    await withCluster(async (client, cluster) => {
      const [, replicaName] = cluster.owners("k");
      const replica = cluster.nodes.find((node) => node.name === replicaName)!;
      replica.mock.store.set("k", Buffer.from("v"));
      assert.deepEqual(await client.touchMany(["k"], 0), new Map([["k", false]]));
      assert.equal(replica.mock.store.has("k"), false);
    });
  });

  it("a batch touch with a live TTL still fans out to every owner at once (issue #934)", async () => {
    await withCluster(async (client, cluster) => {
      const keys = keysWithPrimary(cluster, names[0], 3, "live-ttl");
      await client.setMany(Object.fromEntries(keys.map((key) => [key, "v"])));
      cluster.nodes[0].mock.setTouchReplyDelay(300);
      const call = client.touchMany(keys, 30);
      await waitFor(
        () => cluster.nodes[1].mock.multiTouchFrames().length === 1,
        "the replica to see the frame before the primary answers",
      );
      assert.deepEqual(await call, new Map(keys.map((key) => [key, true])));
    });
  });

  it("an expiring batch touch whose reply was lost is not resent (issue #901)", async () => {
    // R=1 and keys on both nodes: the node that loses its reply is the
    // primary of some keys only. The old code resent the frame, found the
    // keys gone and reported them missing without an error.
    await withCluster(
      async (client, cluster) => {
        const lostKeys = keysWithPrimary(cluster, names[0], 4, "exp-a");
        const liveKeys = keysWithPrimary(cluster, names[1], 4, "exp-b");
        const keys = [...lostKeys, ...liveKeys];
        await client.setMany(Object.fromEntries(keys.map((key) => [key, `v-${key}`])));
        const primary = cluster.nodes[0].mock;
        primary.dropAfterTouchOnce();
        await assert.rejects(
          () => client.touchMany(keys, 0),
          (error: unknown) => {
            assert.ok(error instanceof ConnectionLostError);
            assert.ok(!(error instanceof WrongNodeError));
            assert.equal(error.requestWasSent, true);
            return true;
          },
        );
        assert.equal(primary.multiTouchFrames().filter((frame) => frame.ttl === 0).length, 1);
      },
      undefined,
      1,
    );
  });

  it("an expiring batch getAndTouch whose reply was lost is not resent (issue #901)", async () => {
    await withCluster(
      async (client, cluster) => {
        const lostKeys = keysWithPrimary(cluster, names[0], 4, "exp-a");
        const liveKeys = keysWithPrimary(cluster, names[1], 4, "exp-b");
        const keys = [...lostKeys, ...liveKeys];
        await client.setMany(Object.fromEntries(keys.map((key) => [key, `v-${key}`])));
        const primary = cluster.nodes[0].mock;
        primary.dropAfterTouchOnce();
        await assert.rejects(
          () => client.getManyAndTouch(keys, 0),
          (error: unknown) => {
            assert.ok(error instanceof PartialConnectionLostError);
            assert.ok(!(error instanceof WrongNodeError));
            assert.equal(error.requestWasSent, true);
            assert.match(error.message, /could not reach the primary of 4 of 8 keys/);
            assert.deepEqual(sorted([...(error.partialValues as Map<string, string>).keys()]), sorted(liveKeys));
            return true;
          },
        );
        assert.equal(primary.multiTouchFrames().filter((frame) => frame.ttl === 0).length, 1);
      },
      undefined,
      1,
    );
  });

  it("an expiring batch still retries keys that were never sent (issue #901)", async () => {
    await withCluster(async (client, cluster) => {
      const keys = Array.from({ length: 12 }, (_, i) => `k${i}`);
      const values = Object.fromEntries(keys.map((key) => [key, `v-${key}`]));
      const owner = cluster.nodes.find((node) => node.name === cluster.owners(keys[0])[0])!;
      await client.setMany(values);
      owner.mock.answerMultiWrongNodeTimes(keys[0], 1);
      assert.deepEqual(await client.getManyAndTouch(keys, 0), new Map(Object.entries(values)));
      await client.setMany(values);
      owner.mock.answerMultiWrongNodeTimes(keys[0], 1);
      const touched = await client.touchMany(keys, 0);
      assert.equal(touched.size, keys.length);
      assert.equal([...touched.values()].every(Boolean), true);
    });
  });

  it("an expiring batch with an unreachable primary still gets its second pass (issue #901)", async () => {
    // A dead primary was never sent anything: the keys are retried after a
    // refresh as before, then reported as a connection loss.
    await withCluster(
      async (client, cluster) => {
        const deadKeys = keysWithPrimary(cluster, names[0], 3, "dead");
        const liveKeys = keysWithPrimary(cluster, names[1], 3, "live");
        const keys = [...deadKeys, ...liveKeys];
        await client.setMany(Object.fromEntries(keys.map((key) => [key, `v-${key}`])));
        await cluster.nodes[0].mock.close();
        await waitFor(() => memberConnectionClosed(client, names[0]), "the client to see the FIN");
        const liveFramesBefore = cluster.nodes[1].mock.multiTouchFrames().length;
        await assert.rejects(
          () => client.getManyAndTouch(keys, 0),
          (error: unknown) => {
            assert.ok(error instanceof PartialConnectionLostError);
            assert.equal(error.requestWasSent, false);
            assert.match(error.message, /could not reach the primary of 3 of 6 keys/);
            assert.deepEqual(sorted([...(error.partialValues as Map<string, string>).keys()]), sorted(liveKeys));
            return true;
          },
        );
        // The second pass sent the dead keys only, never the live ones again.
        assert.equal(cluster.nodes[1].mock.multiTouchFrames().length, liveFramesBefore + 1);
      },
      undefined,
      1,
    );
  });

  it("a replica that fails does not fail the primary's answer", async () => {
    await withCluster(
      async (client, cluster) => {
        const keys = keysWithPrimary(cluster, names[0], 3);
        const values = Object.fromEntries(keys.map((key) => [key, `v-${key}`]));
        await client.setMany(values);
        // names[1] is the replica of all three, and only a replica.
        // Counted per key, as setMany counts a failed replica leg.
        assert.deepEqual(await client.getManyAndTouch(keys, 30), new Map(Object.entries(values)));
        assert.equal(client.stats().replicaWriteFailures, 3);
        assert.equal([...(await client.touchMany(keys, 30)).values()].every(Boolean), true);
        assert.equal(client.stats().replicaWriteFailures, 6);
      },
      [{}, { withoutMultiTouch: true }],
    );
  });

  it("a primary that predates y throws ServerTooOldError, not a connection loss", async () => {
    // A release that knows `t` but not `y`: its `En` closes the connection,
    // and the batch code sees it as a failed leg, not as a thrown error — it
    // must still come out as ServerTooOldError.
    await withCluster(
      async (client, cluster) => {
        const keys = keysWithPrimary(cluster, names[0], 3);
        await client.setMany(Object.fromEntries(keys.map((key) => [key, "v"])));
        await assert.rejects(() => client.getManyAndTouch(keys, 30), ServerTooOldError);
        await assert.rejects(() => client.touchMany(keys, 30), ServerTooOldError);
        // The single-key touch is untouched: that node knows `t`.
        assert.equal(await client.touch(keys[0], 30), true);
      },
      [{ withoutMultiTouch: true }, {}],
    );
  });

  it("a primary that predates y hands back the hits other primaries returned (issue #924)", async () => {
    // getManyAndTouch(ttl=0) consumes the values the other primaries
    // return, so an `En` from one primary must not throw them away.
    await withCluster(
      async (client, cluster) => {
        const oldKeys = keysWithPrimary(cluster, names[0], 2, "old");
        const newKeys = keysWithPrimary(cluster, names[1], 2, "new");
        const values = Object.fromEntries([...oldKeys, ...newKeys].map((key) => [key, `v-${key}`]));
        await client.setMany(values);
        await assert.rejects(
          () => client.getManyAndTouch([...oldKeys, ...newKeys], 0),
          (error: unknown) => {
            assert.ok(error instanceof PartialServerTooOldError);
            assert.ok(error instanceof ServerTooOldError);
            assert.equal(error.command, "y");
            assert.deepEqual(error.partialValues, new Map(newKeys.map((key) => [key, `v-${key}`])));
            return true;
          },
        );
        // The ttl=0 call above consumed them: this is the loss.
        assert.equal((await client.getMany(newKeys)).size, 0);
        await client.setMany(values);
        await assert.rejects(
          () => client.getManyAndTouchBytes([...oldKeys, ...newKeys], 30),
          (error: unknown) => {
            assert.ok(error instanceof PartialServerTooOldError);
            assert.deepEqual(error.partialValues, new Map(newKeys.map((key) => [key, Buffer.from(`v-${key}`)])));
            return true;
          },
        );
        // A plain touch has nothing partial worth attaching.
        await assert.rejects(
          () => client.touchMany([...oldKeys, ...newKeys], 30),
          (error: unknown) => {
            assert.ok(error instanceof ServerTooOldError);
            assert.ok(!(error instanceof PartialServerTooOldError));
            return true;
          },
        );
        // Nothing resolved elsewhere: the bare error, as before.
        await assert.rejects(
          () => client.getManyAndTouch(oldKeys, 30),
          (error: unknown) => {
            assert.ok(error instanceof ServerTooOldError);
            assert.ok(!(error instanceof PartialServerTooOldError));
            return true;
          },
        );
      },
      [{ withoutMultiTouch: true }, {}],
    );
  });

  it("a primary that predates y is not redialed or resent: one frame, then ServerTooOldError", async () => {
    // `En` is the node's final answer: a second pass would dial the same
    // node again and be refused the same way.
    for (const get of [false, true]) {
      await withCluster(
        async (client, cluster) => {
          const keys = keysWithPrimary(cluster, names[0], 3);
          await client.setMany(Object.fromEntries(keys.map((key) => [key, "v"])));
          const old = cluster.nodes[0].mock;
          const connectionsBefore = old.connectionCount();
          await assert.rejects(
            () => (get ? client.getManyAndTouch(keys, 30) : client.touchMany(keys, 30)),
            (error: unknown) => {
              assert.ok(error instanceof ServerTooOldError);
              assert.equal(error.command, "y");
              return true;
            },
          );
          assert.equal(old.multiTouchFrames().length, 1);
          assert.equal(old.connectionCount(), connectionsBefore);
        },
        [{ withoutMultiTouch: true }, {}],
      );
    }
  });

  it("a get the node rejects with En is final: one frame, no redial", async () => {
    // Issue #2184: the same frame on a new connection is refused the same
    // way, so the refresh-and-retry does not resend it (as in Go and Rust).
    await withCluster(
      async (client, cluster) => {
        const key = keysWithPrimary(cluster, names[0], 1)[0];
        const node = cluster.nodes[0].mock;
        const connectionsBefore = node.connectionCount();
        await assert.rejects(
          () => client.get(key),
          (error: unknown) => {
            assert.ok(error instanceof ConnectionLostError);
            assert.match(error.message, /unexpected response from server: E/);
            return true;
          },
        );
        assert.equal(node.getCount(), 1);
        assert.equal(node.connectionCount(), connectionsBefore);
      },
      [{ rejectGets: true }, {}],
      1,
    );
  });

  it("a primary that predates t is asked once by a single-key call", async () => {
    // Issue #902: `En` is final, so no redial and resend.
    for (const get of [false, true]) {
      await withCluster(
        async (client, cluster) => {
          const key = keysWithPrimary(cluster, names[0], 1)[0];
          await client.set(key, "v");
          const old = cluster.nodes[0].mock;
          const before = old.touches().filter((touch) => touch.key === key).length;
          await assert.rejects(() => (get ? client.getAndTouch(key, 30) : client.touch(key, 30)), ServerTooOldError);
          assert.equal(old.touches().filter((touch) => touch.key === key).length - before, 1);
        },
        [{ withoutTouch: true }, {}],
      );
    }
  });

  it("an unreachable primary is a connection loss with the other hits attached", async () => {
    // R=1: the only owner of some keys is gone. Nothing answered `W`, so
    // the error is not the wrong-node one, and no replica stands in.
    await withCluster(
      async (client, cluster) => {
        const keys = Array.from({ length: 24 }, (_, i) => `k${i}`);
        await client.setMany(Object.fromEntries(keys.map((key) => [key, `v${key}`])));
        const liveKeys = keys.filter((key) => cluster.owners(key)[0] === names[1]);
        assert.ok(liveKeys.length > 0 && liveKeys.length < keys.length);
        await cluster.nodes[0].mock.close();
        await waitFor(() => memberConnectionClosed(client, names[0]), "the client to see the FIN");
        await assert.rejects(
          () => client.getManyAndTouch(keys, 30),
          (error: unknown) => {
            assert.ok(error instanceof PartialConnectionLostError);
            assert.ok(!(error instanceof WrongNodeError));
            assert.deepEqual(sorted([...(error.partialValues as Map<string, string>).keys()]), sorted(liveKeys));
            return true;
          },
        );
        await assert.rejects(
          () => client.touchMany(keys, 30),
          (error: unknown) => {
            assert.ok(error instanceof Error);
            assert.ok(!(error instanceof WrongNodeError) && !(error instanceof PartialConnectionLostError));
            return true;
          },
        );
      },
      undefined,
      1,
    );
  });

  it("a chunk that fails in the cluster moves only the tail to the retry", async () => {
    await withCluster(async (client, cluster) => {
      const keys = keysWithPrimary(cluster, names[0], MAX_BATCH_KEYS + 50, "chunk");
      const values = Object.fromEntries(keys.map((key) => [key, `v-${key}`]));
      await client.setMany(values);
      const primary = cluster.nodes[0].mock;
      const before = primary.multiTouchFrames().length;
      primary.failMultiTouchAfter(1);
      assert.deepEqual(await client.getManyAndTouch(keys, 30), new Map(Object.entries(values)));
      // Chunk 1 answered; chunk 2 (the last 50) died once and was sent
      // again alone — chunk 1's keys were not resent.
      assert.deepEqual(
        primary
          .multiTouchFrames()
          .slice(before)
          .map((frame) => [frame.keys.length, frame.get]),
        [
          [MAX_BATCH_KEYS, true],
          [50, true],
          [50, true],
        ],
      );
    });
  });

  for (const get of [false, true]) {
    it(`${get ? "getManyAndTouch" : "touchMany"} with ttl 0 loses only the chunk whose frame was written and sends the chunks after it`, async () => {
      await withCluster(async (client, cluster) => {
        const keys = keysWithPrimary(cluster, names[0], 3 * MAX_BATCH_KEYS, "lost");
        await client.setMany(Object.fromEntries(keys.map((key) => [key, `v-${key}`])));
        const primary = cluster.nodes[0].mock;
        const before = primary.multiTouchFrames().length;
        // Chunk 1 is answered; the connection dies on chunk 2, after its
        // frame was written. Chunk 3 was never sent.
        primary.failMultiTouchAfter(1);
        const call = get ? client.getManyAndTouch(keys, 0) : client.touchMany(keys, 0);
        await assert.rejects(call, (error: unknown) => {
          assert.ok(error instanceof ConnectionLostError);
          assert.equal(error.requestWasSent, true);
          // Only chunk 2 is reported as lost, not the unsent chunk 3 as well
          // (a plain touchMany rethrows the connection's own error).
          if (get)
            assert.match(error.message, new RegExp(`could not reach the primary of ${MAX_BATCH_KEYS} of ${keys.length} keys`));
          return true;
        });
        // Chunk 3 went to the retry pass instead of being given up on: its
        // frame reaches the node and the keys are expired there.
        const frames = primary.multiTouchFrames().slice(before);
        assert.deepEqual(
          frames.map((frame) => frame.keys.length),
          [MAX_BATCH_KEYS, MAX_BATCH_KEYS, MAX_BATCH_KEYS],
        );
        assert.deepEqual(frames[2].keys, keys.slice(2 * MAX_BATCH_KEYS));
        for (const key of keys.slice(2 * MAX_BATCH_KEYS)) assert.equal(primary.store.has(key), false);
      });
    });
  }

  it("is scoped to its namespace in a cluster", async () => {
    await withCluster(async (client, cluster) => {
      const users = client.namespace("users");
      await users.setMany({ a: "1", b: "2" });
      assert.deepEqual(
        await client.touchMany(["a", "b"], 30),
        new Map([
          ["a", false],
          ["b", false],
        ]),
      );
      assert.deepEqual(
        await users.getManyAndTouch(["a", "b"], 30),
        new Map([
          ["a", "1"],
          ["b", "2"],
        ]),
      );
      for (const node of cluster.nodes) {
        assert.deepEqual(new Set(node.mock.multiTouchFrames().map((frame) => frame.namespace)), new Set(["", "users"]));
      }
    });
  });

  it("pure-replica legs may run in the background", async () => {
    await withCluster(
      async (client, cluster) => {
        const keys = keysWithPrimary(cluster, names[0], 3);
        const values = Object.fromEntries(keys.map((key) => [key, `v-${key}`]));
        await client.setMany(values);
        assert.deepEqual(await client.getManyAndTouch(keys, 55), new Map(Object.entries(values)));
        // The replica's plain frame is not awaited, but it does land.
        await waitFor(() => keys.every((key) => cluster.nodes[1].mock.ttlOf(key) === 55), "the background replica touch");
      },
      undefined,
      2,
      { fireAndForgetReplicas: true },
    );
  });
});

describe("NanocachedClient non-idempotent retry on connection loss (issue #225)", () => {
  const names = ["5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6", "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47"];

  async function startReplicatedCluster() {
    const [nodeA, nodeB] = await Promise.all([startMockNode(), startMockNode()]);
    const nodes = [
      { name: names[0], mock: nodeA },
      { name: names[1], mock: nodeB },
    ];
    const discovery = await startMockDiscovery(
      nodes.map(({ name, mock }) => ({ name, address: mock.address })),
      { replication: 2 },
    );

    return {
      nodes,
      discovery,
      ownerOf(key: string) {
        const ring = new HashRing(names);
        const [primary, replica] = ring.owners(Buffer.from(key), 2);
        return {
          primary: nodes.find(({ name }) => name === primary)!,
          replica: nodes.find(({ name }) => name === replica)!,
        };
      },
      close: async () => {
        await Promise.all([discovery.close(), nodeA.close(), nodeB.close()]);
      },
    };
  }

  it("incr: retries and succeeds when the primary connection died before the request could ever be written", async () => {
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
    try {
      const key = "incr-redial-before-write";
      const { primary } = cluster.ownerOf(key);
      await client.set(key, "10");

      // The connection dies with nothing outstanding — the FIN lands
      // before `incr` is ever attempted, exactly like a server's idle
      // timeout. `sendOnce`'s closed-at-entry check fires: the frame for
      // this call is never built, so the whole call is provably safe to
      // replay.
      primary.mock.dropConnections();
      await waitFor(() => memberConnectionClosed(client, primary.name), "the client to see the FIN");

      assert.equal(await client.incr(key, 5), 15, "incr must redial and succeed instead of surfacing the dead connection");
      assert.equal(primary.mock.incrCount(), 1, "only the redialed attempt should ever reach the primary");
    } finally {
      await client.close();
      await cluster.close().catch(() => {});
    }
  });

  it("incr: routes around a dead primary once discovery drops it, same as set/delete", async () => {
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
    try {
      const key = "incr-redial-dead-primary";
      const { primary, replica } = cluster.ownerOf(key);
      await client.set(key, "10");

      // Unlike the previous test, the primary is gone for good and
      // discovery has already re-ranked the key onto the replica — this
      // exercises `dialForWrite` wrapping a genuine dial failure (not
      // `sendOnce`'s closed-at-entry branch) as safe to retry.
      await primary.mock.close();
      cluster.discovery.setNodes([{ name: replica.name, address: replica.mock.address }]);
      await waitFor(() => memberConnectionClosed(client, primary.name), "the client to see the FIN");

      assert.equal(await client.incr(key, 5), 15);
      assert.equal(replica.mock.incrCount(), 1);
    } finally {
      await client.close();
      await cluster.close().catch(() => {});
    }
  });

  it("incr: reroutes when a refresh removes the primary while the redial to it is in flight", async () => {
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
    try {
      const key = "incr-redial-loses-race-with-refresh";
      const { primary, replica } = cluster.ownerOf(key);
      await client.set(key, "10"); // on both owners

      primary.mock.dropConnections();
      await waitFor(() => memberConnectionClosed(client, primary.name), "the client to see the FIN");

      // The redial to the primary completes, but a refresh that no longer
      // lists the primary lands before the caller sees the connection.
      cluster.discovery.setNodes([{ name: replica.name, address: replica.mock.address }]);
      const original = (client as any).ensureConnected.bind(client);
      let raced = false;
      (client as any).ensureConnected = async (...args: unknown[]) => {
        const connection = await original(...args);
        if (!raced) {
          raced = true;
          await (client as any).maybeRefreshNodeList({ force: true });
        }
        return connection;
      };

      assert.equal(await client.incr(key, 5), 15, "incr must refresh and reroute to the new primary");
      assert.ok(raced, "the redial must have raced the refresh");
      assert.equal(replica.mock.incrCount(), 1);
      assert.equal(primary.mock.incrCount(), 0, "the removed primary never saw the request");
    } finally {
      await client.close();
      await cluster.close().catch(() => {});
    }
  });

  it("incr: does not replay through the outer withWrongNodeRetry when the primary applied it and only the reply was lost", async () => {
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
    try {
      const key = "incr-applied-ack-lost";
      const { primary } = cluster.ownerOf(key);
      await client.set(key, "10");

      // The primary reads and applies the `i`, then the connection dies
      // before the `I` reply is written — the request was, by
      // construction, already handed to the socket, so
      // `ConnectionLostError.requestWasSent` defaults to `true` and the
      // outer `withWrongNodeRetry({ nonIdempotent: true })` must not
      // replay the whole call.
      primary.mock.dropAfterIncrOnce();
      await assert.rejects(client.incr(key, 5), ConnectionLostError);

      assert.equal(primary.mock.incrCount(), 1, "the increment must never be replayed");
      // Applied exactly once — asserted via a subsequent get, on a fresh
      // (redialed) connection, exactly as the issue's acceptance test
      // describes.
      assert.equal(await client.get(key), "15");
    } finally {
      await client.close();
      await cluster.close().catch(() => {});
    }
  });

  it("replace: does not replay through the outer withWrongNodeRetry when the primary applied it and only the reply was lost", async () => {
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
    try {
      const key = "replace-applied-ack-lost";
      const { primary } = cluster.ownerOf(key);
      await client.set(key, "v1");
      const { token } = (await client.getWithToken(key))!;

      // Same shape as the incr test above, for `k` (CAS) instead of `i`.
      primary.mock.dropAfterCasOnce();
      await assert.rejects(client.replace(key, token, "v2"), ConnectionLostError);

      assert.equal(primary.mock.casCount(), 1, "the CAS must never be replayed");
      // Applied exactly once (not reported as a mismatch by a replay) —
      // asserted via a subsequent read, on a fresh connection.
      assert.equal(await client.get(key), "v2");
    } finally {
      await client.close();
      await cluster.close().catch(() => {});
    }
  });
});

describe("NanocachedClient fire-and-forget replica writes (fire-and-forget replica writes)", () => {
  const names = ["5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6", "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47"];

  // A "did it wait for the mock's delay" assertion can't compare the
  // measured elapsed time against the delay exactly: setTimeout's firing
  // clock and Date.now() aren't the same clock, so an 80ms delay can be
  // observed as 79ms. Slack the lower bound by this much rather than
  // asserting on the boundary; still miles away from the ~0ms an
  // immediate return would show.
  const TIMING_TOLERANCE_MS = 20;

  async function startReplicatedCluster() {
    const [nodeA, nodeB] = await Promise.all([startMockNode(), startMockNode()]);
    const nodes = [
      { name: names[0], mock: nodeA },
      { name: names[1], mock: nodeB },
    ];
    const discovery = await startMockDiscovery(
      nodes.map(({ name, mock }) => ({ name, address: mock.address })),
      { replication: 2 },
    );

    return {
      nodes,
      discovery,
      ownerOf(key: string) {
        const ring = new HashRing(names);
        const [primary, replica] = ring.owners(Buffer.from(key), 2);
        return {
          primary: nodes.find(({ name }) => name === primary)!,
          replica: nodes.find(({ name }) => name === replica)!,
        };
      },
      close: async () => {
        await Promise.all([discovery.close(), nodeA.close(), nodeB.close()]);
      },
    };
  }

  afterEach(() => {
    FIRE_AND_FORGET_TUNING.maxInFlight = 32;
  });

  it("by default, a write still waits for the replica leg", async () => {
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
    try {
      const { replica } = cluster.ownerOf("k");
      replica.mock.delaySets(80);

      const start = Date.now();
      await client.set("k", "v");
      assert.ok(Date.now() - start >= 80 - TIMING_TOLERANCE_MS, "set() should have waited for the replica");
    } finally {
      await client.close();
      await cluster.close();
    }
  });

  it("returns as soon as the primary acks when enabled", async () => {
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({
      addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }],
      fireAndForgetReplicas: true,
    });
    try {
      const { replica } = cluster.ownerOf("k");
      replica.mock.delaySets(200);

      const start = Date.now();
      await client.set("k", "v");
      assert.ok(Date.now() - start < 200, "set() should not have waited for the replica");

      await waitFor(() => replica.mock.store.has("k"), "the background write to land on the replica");
    } finally {
      await client.close();
      await cluster.close();
    }
  });

  it("falls back to synchronous past the in-flight cap", async () => {
    FIRE_AND_FORGET_TUNING.maxInFlight = 2;

    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({
      addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }],
      fireAndForgetReplicas: true,
    });
    try {
      const { replica } = cluster.ownerOf("k");
      replica.mock.delaySets(150);

      const elapsed = await Promise.all(
        Array.from({ length: 3 }, async () => {
          const start = Date.now();
          await client.set("k", "v");
          return Date.now() - start;
        }),
      );

      assert.ok(
        elapsed.some((ms) => ms >= 150 - TIMING_TOLERANCE_MS),
        `expected at least one call to fall back to synchronous, got ${String(elapsed)}`,
      );
      assert.ok(
        elapsed.some((ms) => ms < 150),
        `expected at least one call to return fast, got ${String(elapsed)}`,
      );
    } finally {
      await client.close();
      await cluster.close();
    }
  });

  it("close() drains in-flight background replica writes", async () => {
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({
      addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }],
      fireAndForgetReplicas: true,
    });
    try {
      const { replica } = cluster.ownerOf("k");
      replica.mock.delaySets(80);

      await client.set("k", "v");
      // The drain contract (fire-and-forget replica writes as amended by issue #47 item 3):
      // close() resolves only after the in-flight replica write finished.
      await client.close();
      assert.ok(replica.mock.store.has("k"), "close() resolved before the background replica write finished");
    } finally {
      await cluster.close();
    }
  });

  it("close() drains incr()'s fire-and-forget replica leg too (issue #233)", async () => {
    // incrOnOwners forwards the primary's result to replicas as an
    // ordinary set() (see its doc comment), so it goes through the exact
    // same fireAndForgetReplicas/backgroundReplicaWrites machinery as a
    // plain set() — this pins that its background leg promise is the
    // real one (tracked for close()'s drain), not a discarded
    // placeholder (issue #233: incrOnOwners/casOnOwners/casDeleteOnOwners
    // used to swap the real leg promise for a resolved one, mirroring the
    // bug #188 fixed for writeToOwners).
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({
      addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }],
      fireAndForgetReplicas: true,
    });
    try {
      const { replica } = cluster.ownerOf("k");
      // incr() on a missing key answers `N` and never touches a replica
      // at all (see incrOnOwners's own early return) — seed a numeric
      // value first (undelayed) so the increment itself actually
      // succeeds and reaches the replica-forwarding path this test means
      // to exercise; only *then* slow the replica down, so the seed
      // write's own replica leg doesn't also get caught by the delay.
      await client.set("k", "10");
      replica.mock.delaySets(80);

      await client.incr("k", 1);
      await client.close();
      // The seed write above already left "k" on the replica, so mere
      // presence wouldn't prove the delayed incr-forward landed — the
      // *value* must be the incremented one.
      assert.equal(
        replica.mock.store.get("k")?.toString(),
        "11",
        "close() resolved before incr()'s background replica write finished",
      );
    } finally {
      await cluster.close();
    }
  });

  it("close() loops its drain instead of only awaiting one snapshot (issue #47 item 3)", async () => {
    // A single `if (size > 0) await Promise.allSettled([...snapshot])`
    // misses a leg that registers itself while that one await is already
    // in flight — e.g. a set() mid-maybeRefreshNodeList() when close()
    // takes its snapshot. Reproduced directly here (rather than racing
    // real I/O timing, which can't guarantee landing in that window):
    // register a second leg from inside the first leg's own completion,
    // exactly modeling "one more leg shows up mid-drain".
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({
      addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }],
      fireAndForgetReplicas: true,
    });
    try {
      const backgroundWrites: Set<Promise<void>> = (client as any).backgroundReplicaWrites;

      let secondLegStarted = false;
      let secondLegDone = false;
      const firstLeg = new Promise<void>((resolve) => setTimeout(resolve, 20)).then(() => {
        secondLegStarted = true;
        const secondLeg = new Promise<void>((resolve) => setTimeout(resolve, 20)).then(() => {
          secondLegDone = true;
        });
        backgroundWrites.add(secondLeg);
        void secondLeg.finally(() => backgroundWrites.delete(secondLeg));
      });
      backgroundWrites.add(firstLeg);
      void firstLeg.finally(() => backgroundWrites.delete(firstLeg));

      await client.close();

      assert.ok(secondLegStarted, "test setup: the second leg never registered");
      assert.ok(secondLegDone, "close() resolved before a leg registered mid-drain finished");
    } finally {
      await cluster.close();
    }
  });

  it("close() waits for a replica write racing its own drain instead of abandoning it (issue #47 item 3)", async () => {
    // End-to-end companion to the deterministic loop test above: a burst
    // of real writes overlapping a concurrent close() — some inevitably
    // land between acking on the primary and registering their replica
    // leg right as close() takes its snapshot. Not guaranteed to hit that
    // exact window on every run, but the assertion holds regardless:
    // nothing may land on the replica after close() has already resolved
    // — if it does, a leg was abandoned mid-drain instead of waited for.
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({
      addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }],
      fireAndForgetReplicas: true,
    });
    try {
      const { replica } = cluster.ownerOf("k");
      replica.mock.delaySets(15);

      const total = 40;
      const writes: Promise<void>[] = [];
      let closePromise: Promise<void> | null = null;
      for (let i = 0; i < total; i++) {
        writes.push(client.set(`k${i}`, "v").catch(() => {}));
        if (i === Math.floor(total / 2) && closePromise === null) {
          closePromise = client.close();
        }
      }
      await Promise.all(writes);
      await closePromise;

      const sizeAtClose = replica.mock.store.size;
      await new Promise((resolve) => setTimeout(resolve, 100));
      assert.equal(
        replica.mock.store.size,
        sizeAtClose,
        "a replica write landed after close() had already resolved — it was abandoned mid-drain",
      );
    } finally {
      await cluster.close();
    }
  });

  // The caller's key and value buffers stay theirs once the promise has
  // resolved, even though a background replica leg has not been written
  // yet: the replica's connection is held busy, the caller overwrites its
  // buffers after the call returns, and the leg must still carry the bytes
  // the call was made with.
  describe("a background replica leg does not read the caller's buffers after the call resolved", () => {
    const cases: {
      name: string;
      seed?: string;
      call: (client: NanocachedClient, key: Uint8Array, value: Uint8Array) => Promise<unknown>;
      check: (replica: MockNode) => void;
    }[] = [
      {
        name: "set",
        seed: "init",
        call: (client, key, value) => client.set(key, value),
        check: (replica) => {
          assert.deepEqual(storeOf(replica), [["k", "init-replaced"]]);
        },
      },
      {
        name: "delete",
        seed: "init",
        call: (client, key) => client.delete(key),
        check: (replica) => {
          assert.deepEqual(storeOf(replica), []);
        },
      },
      {
        name: "touch",
        seed: "init",
        call: (client, key) => client.touch(key, 77),
        check: (replica) => {
          assert.equal(replica.ttlOf("k"), 77);
          assert.deepEqual(storeOf(replica), [["k", "init"]]);
        },
      },
      {
        name: "getAndTouchBytes",
        seed: "init",
        call: (client, key) => client.getAndTouchBytes(key, 77),
        check: (replica) => {
          assert.equal(replica.ttlOf("k"), 77);
          assert.deepEqual(storeOf(replica), [["k", "init"]]);
        },
      },
      {
        name: "incr",
        seed: "5",
        call: (client, key) => client.incr(key),
        check: (replica) => {
          assert.deepEqual(storeOf(replica), [["k", "6"]]);
        },
      },
      {
        name: "replace",
        seed: "init",
        call: (client, key, value) => client.replace(key, contentDigest(Buffer.from("init")), value),
        check: (replica) => {
          assert.deepEqual(storeOf(replica), [["k", "init-replaced"]]);
        },
      },
      {
        name: "deleteIfMatches",
        seed: "init",
        call: (client, key) => client.deleteIfMatches(key, contentDigest(Buffer.from("init"))),
        check: (replica) => {
          assert.deepEqual(storeOf(replica), []);
        },
      },
    ];

    const storeOf = (node: MockNode): [string, string][] =>
      [...node.store.entries()].map(([key, value]) => [key, value.toString()]);

    for (const { name, seed, call, check } of cases) {
      it(name, async () => {
        const cluster = await startReplicatedCluster();
        const client = await NanocachedClient.connect({
          addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }],
          fireAndForgetReplicas: true,
        });
        try {
          const { primary, replica } = cluster.ownerOf("k");
          for (const node of [primary, replica]) node.mock.store.set("k", Buffer.from(seed!));
          const connection = await (client as any).memberConnection(replica.name);
          let release!: () => void;
          connection.writeGate = new Promise<void>((resolve) => (release = resolve));

          const key = Buffer.from("k");
          const value = Buffer.from("init-replaced");
          await call(client, key, value);
          // The call has resolved, so the buffers are the caller's again.
          key.fill("Z".charCodeAt(0));
          value.fill("B".charCodeAt(0));
          release();
          await client.close(); // drains the background legs

          check(replica.mock);
        } finally {
          await client.close();
          await cluster.close();
        }
      });
    }
  });
});

describe("NanocachedClient cluster-leg chunked partial success on connection loss (issue #411)", () => {
  const names = ["5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6", "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47"];

  async function startReplicatedCluster() {
    const [nodeA, nodeB] = await Promise.all([startMockNode(), startMockNode()]);
    const nodes = [
      { name: names[0], mock: nodeA },
      { name: names[1], mock: nodeB },
    ];
    const discovery = await startMockDiscovery(
      nodes.map(({ name, mock }) => ({ name, address: mock.address })),
      { replication: 2 },
    );
    return {
      nodes,
      discovery,
      close: async () => {
        await Promise.all([discovery.close(), nodeA.close(), nodeB.close()]);
      },
    };
  }

  it("setMany: a connection failure on one owner's chunk 2 doesn't overcount replicaWriteFailures for keys chunk 1 already stored", async () => {
    // Regression for the runLeg overcount described in issue #411: with
    // exactly 2 nodes and replication 2, every key's owners are both
    // nodes — one primary, one replica — so one owner's single `o` leg
    // for a batch necessarily mixes primary- and replica-role keys. The
    // bug marked the WHOLE leg (both bookkeeping for retry AND
    // stats().replicaWriteFailures) as failed on any connection error,
    // even for replica-role keys an earlier chunk had already stored for
    // real.
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
    try {
      await client.set("warmup", "1"); // establishes both owners' connections

      const count = 50;
      const valueSize = 50_000; // forces more than one `o` sub-frame per leg
      const values: Record<string, Uint8Array> = {};
      const keys: string[] = [];
      for (let i = 0; i < count; i++) {
        const key = `key-${i}`;
        keys.push(key);
        values[key] = Buffer.alloc(valueSize, i % 256);
      }

      const ring = new HashRing(names);
      const nodeA = cluster.nodes[0];
      const aReplicaRoleKeys = keys.filter((key) => ring.owners(Buffer.from(key), 2)[1] === nodeA.name);
      assert.ok(aReplicaRoleKeys.length > 0, "test setup: expected at least one replica-role key on node A");

      const connectionA: any = (client as any).target.members.get(nodeA.name).connection;
      const originalMultiSet = connectionA.multiSet.bind(connectionA);
      let calls = 0;
      let chunk1Keys: string[] = [];
      mock.method(connectionA, "multiSet", (keyBytes: Buffer[], ...rest: unknown[]) => {
        calls++;
        if (calls === 1) {
          chunk1Keys = keyBytes.map((b) => b.toString("utf8"));
          return originalMultiSet(keyBytes, ...rest);
        }
        return Promise.reject(new ConnectionLostError("nanocached: chunk 2 connection lost"));
      });

      await assert.rejects(client.setManyBytes(values)); // node A's leg stays "down" on the forced-refresh retry too

      const chunk1ReplicaKeys = chunk1Keys.filter((key) => aReplicaRoleKeys.includes(key));
      assert.ok(chunk1ReplicaKeys.length > 0, "test setup: expected at least one replica-role key in node A's first chunk");

      assert.ok(
        client.stats().replicaWriteFailures < aReplicaRoleKeys.length,
        `expected replicaWriteFailures (${client.stats().replicaWriteFailures}) to stay below every A-replica-role key ` +
          `(${aReplicaRoleKeys.length}) — chunk 1's ${chunk1ReplicaKeys.length} already-stored keys must not be counted as failed`,
      );
      for (const key of chunk1ReplicaKeys) {
        assert.ok(nodeA.mock.store.has(key), `expected ${key} (chunk 1, replica-role) to actually be stored on node A`);
      }
    } finally {
      await client.close();
      await cluster.close();
    }
  });
});

describe("fire-and-forget replica leg errors surface when the primary also fails (issue #188)", () => {
  const names = ["5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6", "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47"];

  async function startReplicatedCluster() {
    const [nodeA, nodeB] = await Promise.all([startMockNode(), startMockNode()]);
    const nodes = [
      { name: names[0], mock: nodeA },
      { name: names[1], mock: nodeB },
    ];
    const discovery = await startMockDiscovery(
      nodes.map(({ name, mock }) => ({ name, address: mock.address })),
      { replication: 2 },
    );

    return {
      nodes,
      discovery,
      ownerOf(key: string) {
        const ring = new HashRing(names);
        const [primary, replica] = ring.owners(Buffer.from(key), 2);
        return {
          primary: nodes.find(({ name }) => name === primary)!,
          replica: nodes.find(({ name }) => name === replica)!,
        };
      },
      close: async () => {
        await Promise.all([discovery.close(), nodeA.close(), nodeB.close()]);
      },
    };
  }

  it("set(): a genuine bug on the fire-and-forget replica leg surfaces once the primary fails too", async () => {
    // Regression: writeToOwners' fire-and-forget branch pushed a resolved
    // placeholder into synchronousReplicaWrites instead of the real leg
    // promise, so a non-network error (a programming bug, not a dead
    // replica) from a background replica leg vanished completely even
    // when the primary write failed and the call had to reject with
    // *something* anyway.
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({
      addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }],
      fireAndForgetReplicas: true,
    });
    try {
      const key = "boom-key";
      const { primary, replica } = cluster.ownerOf(key);

      // Establish real connections to both owners first...
      await client.set(key, "v");

      // ...then stub the primary's connection to fail the way a dead
      // connection ordinarily would, and the replica's to simulate a bug
      // in this SDK's own code (a TypeError, not a network-class error).
      const primaryConnection = (client as any).target.members.get(primary.name).connection;
      const replicaConnection = (client as any).target.members.get(replica.name).connection;
      mock.method(primaryConnection, "set", () => Promise.reject(new ConnectionLostError("primary connection lost")));
      mock.method(replicaConnection, "set", () => {
        throw new TypeError("injected programming bug");
      });

      await assert.rejects(client.set(key, "v2"), (error: unknown) => {
        assert.ok(error instanceof TypeError, `expected the replica leg's TypeError to surface, got ${String(error)}`);
        return true;
      });
    } finally {
      await client.close();
      await cluster.close().catch(() => {});
    }
  });

  it("set(): a failed primary is reported without waiting for a hung fire-and-forget replica leg (issue #1240)", async () => {
    // Regression: writeToOwners awaited every background replica leg
    // before reporting a failed primary, so a hung replica delayed the
    // failure (and the refresh-and-retry behind it) by its whole request
    // timeout.
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({
      addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }],
      fireAndForgetReplicas: true,
    });
    const hung: Array<() => void> = [];
    try {
      const key = "hung-replica-key";
      const { primary, replica } = cluster.ownerOf(key);
      await client.set(key, "v");

      const primaryConnection = (client as any).target.members.get(primary.name).connection;
      const replicaConnection = (client as any).target.members.get(replica.name).connection;
      mock.method(primaryConnection, "set", () => Promise.reject(new ConnectionLostError("primary connection lost")));
      mock.method(replicaConnection, "set", () => new Promise<void>((resolve) => hung.push(resolve)));

      const outcome = await Promise.race([
        client.set(key, "v2").then(
          () => "resolved",
          (error: unknown) => (error instanceof ConnectionLostError ? "ConnectionLostError" : `other: ${String(error)}`),
        ),
        delay(2_000).then(() => "still waiting after 2s"),
      ]);
      assert.equal(outcome, "ConnectionLostError");
      assert.ok(hung.length > 0, "the replica leg must have been started");
    } finally {
      for (const release of hung) release();
      await client.close();
      await cluster.close().catch(() => {});
    }
  });

  it("set(): an ordinary connection failure on the fire-and-forget replica leg stays silent, even when the primary fails too", async () => {
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({
      addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }],
      fireAndForgetReplicas: true,
    });
    try {
      const key = "boom-key-2";
      const { primary, replica } = cluster.ownerOf(key);

      await client.set(key, "v");

      // NanocachedError rather than ConnectionLostError here: the latter
      // is retryable (withWrongNodeRetry forces a refresh and retries
      // the whole set() once — isConnectionError), which would run this
      // whole scenario twice and muddy the assertions below. A plain
      // NanocachedError is swallowable (see isSwallowable) but not
      // connection-shaped, so it propagates on the first attempt only —
      // still a fully representative "ordinary, expected failure".
      const primaryConnection = (client as any).target.members.get(primary.name).connection;
      const replicaConnection = (client as any).target.members.get(replica.name).connection;
      mock.method(primaryConnection, "set", () => Promise.reject(new NanocachedError("primary connection lost")));
      mock.method(replicaConnection, "set", () => Promise.reject(new NanocachedError("replica connection lost")));

      await assert.rejects(client.set(key, "v2"), (error: unknown) => {
        assert.ok(
          error instanceof NanocachedError && /primary connection lost/.test(error.message),
          `expected the primary's own error, got ${String(error)}`,
        );
        return true;
      });
      assert.equal(
        client.stats().replicaWriteFailures,
        1,
        "the replica's ordinary connection failure must still be counted as a swallow",
      );
    } finally {
      await client.close();
      await cluster.close().catch(() => {});
    }
  });

  it("setMany(): a genuine bug on a fire-and-forget pure-replica leg surfaces once a primary-holding leg fails too", async () => {
    // Same regression as above, for multiSetPass's fire-and-forget
    // pure-replica legs: a single key at replication 2 makes the
    // replica-owning node's whole leg pure-replica (it holds no primary
    // key at all), so it's fire-and-forget-eligible on its own.
    //
    // Unlike writeToOwners, an ordinary (swallowable) failure on a
    // primary-holding leg never throws in multiSetPass — it's folded
    // into the returned retry list instead (see runLeg's own catch), so
    // it can't stand in for "the primary leg fails" here. The primary's
    // own leg is given a distinct programming bug (RangeError) instead,
    // just to force Promise.all(legs) to reject — the assertion below is
    // that the pure-replica leg's own bug (TypeError) is what actually
    // surfaces, not the primary leg's.
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({
      addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }],
      fireAndForgetReplicas: true,
    });
    try {
      const key = "boom-key";
      const { primary, replica } = cluster.ownerOf(key);

      await client.setMany({ [key]: "v" });

      const primaryConnection = (client as any).target.members.get(primary.name).connection;
      const replicaConnection = (client as any).target.members.get(replica.name).connection;
      mock.method(primaryConnection, "multiSet", () => {
        throw new RangeError("injected primary-leg programming bug");
      });
      mock.method(replicaConnection, "multiSet", () => {
        throw new TypeError("injected pure-replica-leg programming bug");
      });

      await assert.rejects(client.setMany({ [key]: "v2" }), (error: unknown) => {
        assert.ok(error instanceof TypeError, `expected the pure-replica leg's TypeError to surface, got ${String(error)}`);
        return true;
      });
    } finally {
      await client.close();
      await cluster.close().catch(() => {});
    }
  });
});

describe("NanocachedClient read repair (read repair)", () => {
  const names = ["5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6", "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47"];

  async function startReplicatedCluster() {
    const [nodeA, nodeB] = await Promise.all([startMockNode(), startMockNode()]);
    const nodes = [
      { name: names[0], mock: nodeA },
      { name: names[1], mock: nodeB },
    ];
    const discovery = await startMockDiscovery(
      nodes.map(({ name, mock }) => ({ name, address: mock.address })),
      { replication: 2 },
    );

    return {
      nodes,
      discovery,
      ownerOf(key: string) {
        const ring = new HashRing(names);
        const [primary, replica] = ring.owners(Buffer.from(key), 2);
        return {
          primary: nodes.find(({ name }) => name === primary)!,
          replica: nodes.find(({ name }) => name === replica)!,
        };
      },
      close: async () => {
        await Promise.all([discovery.close(), nodeA.close(), nodeB.close()]);
      },
    };
  }

  it("by default, a clean miss on the primary is not repaired", async () => {
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
    try {
      const { primary, replica } = cluster.ownerOf("k");
      replica.mock.store.set("k", Buffer.from("from-replica"));

      assert.equal(await client.get("k"), null);
      assert.ok(!primary.mock.store.has("k"), "primary was repaired despite readRepair being off");
    } finally {
      await client.close();
      await cluster.close();
    }
  });

  it("finds a value on a replica and repairs the primary", async () => {
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({
      addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }],
      readRepair: true,
    });
    try {
      const { primary, replica } = cluster.ownerOf("k");
      replica.mock.store.set("k", Buffer.from("from-replica"));

      assert.equal(await client.get("k"), "from-replica");
      await waitFor(() => primary.mock.store.has("k"), "the primary to be repaired");
      // The original TTL can't be recovered from a GET; a repair must
      // not use TTL 0 (no expiry), which would permanently resurrect
      // already-expired data — see READ_REPAIR_TTL_SECONDS in client.ts.
      assert.equal(primary.mock.lastSetTtl(), 60);
    } finally {
      await client.close();
      await cluster.close();
    }
  });

  // A delete sends its replica legs only after the primary answered, so a
  // read-repair read can see the primary miss and the replica still hit. The
  // write-back waits, re-probes both owners, and writes only if the primary
  // still misses and the replica still holds the same bytes.
  for (const race of ["replica deleted", "primary written"] as const) {
    it(`does not repair when the ${race} during the recheck wait`, async () => {
      const defaults = { ...READ_REPAIR_TUNING };
      READ_REPAIR_TUNING.recheckMinMs = READ_REPAIR_TUNING.recheckMaxMs = 200;
      const cluster = await startReplicatedCluster();
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }],
        readRepair: true,
      });
      try {
        const { primary, replica } = cluster.ownerOf("k");
        replica.mock.store.set("k", Buffer.from("from-replica"));

        assert.equal(await client.get("k"), "from-replica");
        if (race === "replica deleted") replica.mock.store.delete("k");
        else primary.mock.store.set("k", Buffer.from("newer"));
        await Promise.allSettled((client as any).backgroundReplicaWrites);
        if (race === "replica deleted") assert.ok(!primary.mock.store.has("k"), "the deleted value was written back");
        else assert.equal(primary.mock.store.get("k")?.toString(), "newer");
        assert.equal(client.stats().readRepairFailures, 0);
      } finally {
        Object.assign(READ_REPAIR_TUNING, defaults);
        await client.close();
        await cluster.close();
      }
    });
  }

  it("does not overwrite a set acknowledged while the replica's recheck answer is in transit", async () => {
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({
      addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }],
      readRepair: true,
    });
    try {
      const { primary, replica } = cluster.ownerOf("k");
      replica.mock.store.set("k", Buffer.from("old"));

      assert.equal(await client.get("k"), "old");
      replica.mock.delayGets(200);
      await waitFor(() => replica.mock.getCount() === 2, "the recheck to read the replica");
      const landSetOnPrimaryBeforeItsReplicaLeg = () => primary.mock.store.set("k", Buffer.from("new"));
      landSetOnPrimaryBeforeItsReplicaLeg();
      await Promise.allSettled((client as any).backgroundReplicaWrites);
      assert.equal(primary.mock.store.get("k")?.toString(), "new");
      assert.equal(client.stats().readRepairFailures, 0);
    } finally {
      await client.close();
      await cluster.close();
    }
  });

  it("stops a repair whose client was closed during the recheck wait", async () => {
    const defaults = { ...READ_REPAIR_TUNING };
    READ_REPAIR_TUNING.recheckMinMs = READ_REPAIR_TUNING.recheckMaxMs = 200;
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({
      addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }],
      readRepair: true,
    });
    try {
      const { primary, replica } = cluster.ownerOf("k");
      replica.mock.store.set("k", Buffer.from("from-replica"));

      assert.equal(await client.get("k"), "from-replica");
      await client.close(); // drains the waiting repair, which stops
      assert.ok(!primary.mock.store.has("k"), "a closed client wrote the repair");
      assert.equal(primary.mock.getCount(), 1, "a closed client sent the recheck");
      assert.equal(client.stats().readRepairFailures, 0);
    } finally {
      Object.assign(READ_REPAIR_TUNING, defaults);
      await client.close();
      await cluster.close();
    }
  });

  it("waits for the primary read's time, clamped to 5..50 ms, before the recheck", () => {
    assert.equal(readRepairRecheckWaitMs(0), 5);
    assert.equal(readRepairRecheckWaitMs(20), 20);
    assert.equal(readRepairRecheckWaitMs(1000), 50);
  });

  it("stays a clean miss when no owner has the value", async () => {
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({
      addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }],
      readRepair: true,
    });
    try {
      assert.equal(await client.get("nowhere"), null);
    } finally {
      await client.close();
      await cluster.close();
    }
  });

  // The key the caller passed in and the value the call returned are theirs
  // too: the repair write-back to the primary is detached, and the
  // primary's connection is held busy here until the caller has overwritten
  // them.
  for (const reused of ["key", "value"] as const) {
    it(`does not read the caller's ${reused} buffer after the read has resolved`, async () => {
      const cluster = await startReplicatedCluster();
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }],
        readRepair: true,
      });
      try {
        const { primary, replica } = cluster.ownerOf("k");
        replica.mock.store.set("k", Buffer.from("hello"));
        const connection = await (client as any).memberConnection(primary.name);
        // Hold the primary's connection once the miss GET has been answered
        // (only that one: the write-back's own recheck GET follows later).
        let release!: () => void;
        const get = connection.get.bind(connection);
        connection.get = async (...args: unknown[]) => {
          const result = await get(...args);
          connection.get = get;
          connection.writeGate = new Promise<void>((resolve) => (release = resolve));
          return result;
        };

        const key = Buffer.from("k");
        const value = await client.getBytes(key);
        assert.equal(value?.toString(), "hello");
        (reused === "key" ? key : value).fill("Z".charCodeAt(0));
        release();
        // Waited out rather than drained by close(), which stops a repair
        // still in its recheck wait.
        await Promise.allSettled((client as any).backgroundReplicaWrites);

        assert.deepEqual(
          [...primary.mock.store.entries()].map(([k, v]) => [k, v.toString()]),
          [["k", "hello"]],
        );
      } finally {
        await client.close();
        await cluster.close();
      }
    });
  }
});

describe("NanocachedClient hedged reads (issue #64)", () => {
  const names = ["5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6", "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47"];

  // Generous versus the other suites' TIMING_TOLERANCE_MS (20) so this
  // stays green on CI (ubuntu), which the task calling for this suite
  // asked to be treated as noisier than a dev machine.
  const TIMING_TOLERANCE_MS = 30;

  async function startReplicatedCluster() {
    const [nodeA, nodeB] = await Promise.all([startMockNode(), startMockNode()]);
    const nodes = [
      { name: names[0], mock: nodeA },
      { name: names[1], mock: nodeB },
    ];
    const discovery = await startMockDiscovery(
      nodes.map(({ name, mock }) => ({ name, address: mock.address })),
      { replication: 2 },
    );

    return {
      nodes,
      discovery,
      ownerOf(key: string) {
        const ring = new HashRing(names);
        const [primary, replica] = ring.owners(Buffer.from(key), 2);
        return {
          primary: nodes.find(({ name }) => name === primary)!,
          replica: nodes.find(({ name }) => name === replica)!,
        };
      },
      close: async () => {
        await Promise.all([discovery.close(), nodeA.close(), nodeB.close()]);
      },
    };
  }

  async function timed<T>(promise: Promise<T>): Promise<[T, number]> {
    const start = Date.now();
    const value = await promise;
    return [value, Date.now() - start];
  }

  afterEach(() => {
    HEDGE_READ_TUNING.maxLoserLegs = 256;
    HEDGE_READ_TUNING.suspectLateLegs = 32;
  });

  it("rejects readHedgeAfterMs together with viaProxy (issue #488)", async () => {
    await assert.rejects(
      () => NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: 1 }], viaProxy: true, readHedgeAfterMs: 50 }),
      (error: Error) => error instanceof RangeError && error.message.includes("readHedgeAfterMs has no effect with viaProxy"),
    );
  });

  it("rejects ca without tls (issue #488)", async () => {
    await assert.rejects(
      () => NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: 1 }], ca: "/nonexistent/ca.pem" }),
      (error: Error) => error instanceof RangeError && error.message.includes("ca is only used when tls is true"),
    );
  });

  it("rejects a non-positive readHedgeAfterMs", async () => {
    for (const bad of [0, -1]) {
      await assert.rejects(
        () => NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: 1 }], readHedgeAfterMs: bad }),
        RangeError,
      );
    }
  });

  it("a hit from the replica wins over a slow primary", async () => {
    const cluster = await startReplicatedCluster();
    try {
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }],
        readHedgeAfterMs: 50,
      });
      await client.set("k", "v");
      const { primary, replica } = cluster.ownerOf("k");
      primary.mock.delayGets(400);

      const [value, elapsed] = await timed(client.get("k"));

      assert.equal(value, "v");
      assert.ok(elapsed < 400 - TIMING_TOLERANCE_MS, `elapsed was ${elapsed}`);
      assert.ok(elapsed >= 50 - TIMING_TOLERANCE_MS, `elapsed was ${elapsed}`);
      assert.equal(replica.mock.getCount(), 1, "the replica should have been hedged to");

      // The slow primary's leg was left to finish, not cancelled, and
      // close() drained it.
      await client.close();
      assert.equal((client as any).hedgedReads.size, 0);
      assert.equal(primary.mock.getCount(), 1);
    } finally {
      await cluster.close();
    }
  });

  it("falls back to synchronous past the loser-leg in-flight cap (issue #276)", async () => {
    HEDGE_READ_TUNING.maxLoserLegs = 2;

    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({
      addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }],
      readHedgeAfterMs: 50,
    });
    try {
      await client.set("k", "v");
      const { primary, replica } = cluster.ownerOf("k");
      // The replica answers immediately; the primary is slow enough that
      // each concurrent get() hedges to the replica and then leaves the
      // primary's leg pending as a loser once the replica's hit decides
      // the read.
      primary.mock.delayGets(150);

      const elapsed = await Promise.all(
        Array.from({ length: 3 }, async () => {
          const [value, ms] = await timed(client.get("k"));
          assert.equal(value, "v");
          return ms;
        }),
      );

      assert.ok(
        elapsed.some((ms) => ms >= 150 - TIMING_TOLERANCE_MS),
        `expected at least one call to fall back to synchronous, got ${String(elapsed)}`,
      );
      assert.ok(
        elapsed.some((ms) => ms < 150),
        `expected at least one call to return fast, got ${String(elapsed)}`,
      );
      assert.equal(replica.mock.getCount(), 3, "every call should have hedged to the replica");

      await client.close();
      assert.equal((client as any).hedgedReads.size, 0);
      assert.equal(primary.mock.getCount(), 3);
    } finally {
      await cluster.close();
    }
  });

  it("legs of reads still in flight do not count against the loser-leg cap", async () => {
    // The cap bounds the legs left running by reads that have already
    // returned, not the legs of reads still in flight: with the cap at
    // the number of concurrent reads, none of them has a detached leg
    // ahead of it, so every one returns with the replica's answer. The
    // check used to be against every tracked leg, so the other reads'
    // own in-flight primary legs alone met the cap and all three waited
    // for the slow primary.
    HEDGE_READ_TUNING.maxLoserLegs = 3;

    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({
      addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }],
      readHedgeAfterMs: 50,
    });
    try {
      await client.set("k", "v");
      const { primary, replica } = cluster.ownerOf("k");
      primary.mock.delayGets(300);

      const elapsed = await Promise.all(
        Array.from({ length: 3 }, async () => {
          const [value, ms] = await timed(client.get("k"));
          assert.equal(value, "v");
          return ms;
        }),
      );

      for (const ms of elapsed) {
        assert.ok(
          ms < 300 - TIMING_TOLERANCE_MS,
          `expected every call to return with the replica's answer, got ${String(elapsed)}`,
        );
      }
      assert.equal(replica.mock.getCount(), 3);
      assert.equal((client as any).detachedHedgeLegs, 3, "the three primary legs were left running");

      await client.close();
      assert.equal((client as any).hedgedReads.size, 0);
      assert.equal((client as any).detachedHedgeLegs, 0, "the detached legs release their counts");
    } finally {
      await cluster.close();
    }
  });

  it("the last owner started is counted late too", async () => {
    // Once the final owner's leg has started there is no owner left to
    // hedge to, but its silence counts like any other's: the hedge timer
    // is still waited out once for it. It used not to be, so with
    // replication 2 the replica could never be demoted through the keys
    // it is second for.
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({
      addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }],
      readHedgeAfterMs: 50,
    });
    try {
      await client.set("k", "v");
      const { primary, replica } = cluster.ownerOf("k");
      primary.mock.delayGets(400);
      replica.mock.delayGets(400);

      const read = client.get("k");
      // 50 ms: the primary is late and the replica starts; 100 ms: the
      // replica is late too.
      await new Promise((resolve) => setTimeout(resolve, 200));
      assert.equal((client as any).lateHedgeLegs.get(primary.name), 1);
      assert.equal((client as any).lateHedgeLegs.get(replica.name), 1);

      assert.equal(await read, "v");
      const deadline = Date.now() + 5000;
      while ((client as any).lateHedgeLegs.size > 0 && Date.now() < deadline) {
        await new Promise((resolve) => setTimeout(resolve, 10));
      }
      assert.equal((client as any).lateHedgeLegs.size, 0, "both legs release their counts");
    } finally {
      await client.close();
      await cluster.close();
    }
  });

  it("tries a silent primary last once it has enough late legs", async () => {
    HEDGE_READ_TUNING.suspectLateLegs = 2;
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({
      addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }],
      readHedgeAfterMs: 200,
    });
    try {
      await client.set("k", "v");
      const { primary, replica } = cluster.ownerOf("k");
      primary.mock.delayGets(800);

      // Two concurrent reads: both hedge to the replica after the
      // interval, leaving two late legs on the silent primary.
      assert.deepEqual(await Promise.all([client.get("k"), client.get("k")]), ["v", "v"]);
      assert.equal((client as any).lateHedgeLegs.get(primary.name), 2);

      const primaryGetsBefore = primary.mock.getCount();
      const [value, elapsed] = await timed(client.get("k"));

      assert.equal(value, "v");
      assert.ok(elapsed < 100, `elapsed was ${elapsed}: the replica should have been tried first`);
      assert.equal(replica.mock.getCount(), 3);
      assert.equal(primary.mock.getCount(), primaryGetsBefore, "the third read must not add a leg to the silent primary");

      const deadline = Date.now() + 5000;
      while ((client as any).lateHedgeLegs.size > 0 && Date.now() < deadline) {
        await new Promise((resolve) => setTimeout(resolve, 10));
      }
      assert.equal((client as any).lateHedgeLegs.size, 0, "the late legs should release their counts");
    } finally {
      await client.close();
      await cluster.close();
    }
  });

  it("still waits for the primary to settle a miss when it is tried last", async () => {
    HEDGE_READ_TUNING.suspectLateLegs = 1;
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({
      addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }],
      readHedgeAfterMs: 200,
    });
    const releases: Array<() => void> = [];
    try {
      const { primary, replica } = cluster.ownerOf("absent");
      for (let i = 0; i < 5; i++) {
        // as if the primary had stopped answering
        (client as any).countLateLeg(primary.name, new Promise<void>((resolve) => releases.push(resolve)));
      }
      primary.mock.delayGets(300);

      const [value, elapsed] = await timed(client.get("absent"));

      assert.equal(value, null);
      assert.equal(replica.mock.getCount(), 1);
      assert.equal(primary.mock.getCount(), 1, "a replica's miss is provisional");
      assert.ok(elapsed >= 300 - TIMING_TOLERANCE_MS, `elapsed was ${elapsed}: the primary's answer is waited for`);
    } finally {
      for (const release of releases) release();
      await client.close();
      await cluster.close();
    }
  });

  it("does not reorder when every owner is silent or none is", async () => {
    HEDGE_READ_TUNING.suspectLateLegs = 2;
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({
      addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }],
      readHedgeAfterMs: 200,
    });
    try {
      const c = client as any;
      const names = ["a", "b"];
      assert.deepEqual(c.demoteSilentOwners(names), names);
      c.lateHedgeLegs.set("a", 1);
      assert.deepEqual(c.demoteSilentOwners(names), names);
      c.lateHedgeLegs.set("a", 2);
      assert.deepEqual(c.demoteSilentOwners(names), ["b", "a"]);
      assert.deepEqual(names, ["a", "b"], "the caller's array is untouched");
      c.lateHedgeLegs.set("b", 2);
      assert.deepEqual(c.demoteSilentOwners(names), names);
      c.lateHedgeLegs.clear();
    } finally {
      await client.close();
      await cluster.close();
    }
  });

  it("a burst of reads to a healthy node demotes nothing", async () => {
    // Legs are counted only once late, so concurrency alone must not push
    // a healthy owner behind its replica.
    HEDGE_READ_TUNING.suspectLateLegs = 2;
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({
      addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }],
      readHedgeAfterMs: 200,
    });
    try {
      await client.set("k", "v");
      const { primary, replica } = cluster.ownerOf("k");

      const values = await Promise.all(Array.from({ length: 100 }, () => client.get("k")));

      assert.deepEqual(values, Array(100).fill("v"));
      assert.equal((client as any).lateHedgeLegs.size, 0);
      assert.equal(primary.mock.getCount(), 100);
      assert.equal(replica.mock.getCount(), 0);
    } finally {
      await client.close();
      await cluster.close();
    }
  });

  it("a hedge leg racing close() is refused, not registered (#91)", async () => {
    const cluster = await startReplicatedCluster();
    try {
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }],
        readHedgeAfterMs: 50,
      });
      await client.set("k", "v");

      // Simulate close() having begun: the flag is set and the drain has
      // already run. A read that only now reaches leg registration must not
      // slip a leg in — start() must reject instead of dialing against a
      // connection teardown is closing (issue #91). Setting `closed`
      // directly reproduces exactly the state start() sees at that point.
      (client as any).closed = true;
      const op = async () => {
        throw new Error("the leg must never be dialed after close() began");
      };
      await assert.rejects((client as any).readHedged("k", op, ["a", "b"]), AlreadyClosedError);
      assert.equal((client as any).hedgedReads.size, 0, "no hedge leg may be registered after close() began");

      // Restore so close() runs its real teardown rather than the
      // already-closed warning-and-return path.
      (client as any).closed = false;
      await client.close();
    } finally {
      await cluster.close();
    }
  });

  it("a fast primary is never hedged", async () => {
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({
      addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }],
      readHedgeAfterMs: 50,
    });
    try {
      await client.set("k", "v");
      const { replica } = cluster.ownerOf("k");
      for (let i = 0; i < 5; i++) {
        assert.equal(await client.get("k"), "v");
      }
      assert.equal(replica.mock.getCount(), 0);
    } finally {
      await client.close();
      await cluster.close();
    }
  });

  it("a replica miss waits for the primary", async () => {
    // Hedging must never turn a hit into a miss: the replica lacks the
    // copy and answers first, but the primary's answer is what counts.
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({
      addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }],
      readHedgeAfterMs: 50,
    });
    try {
      await client.set("k", "v");
      const { primary, replica } = cluster.ownerOf("k");
      replica.mock.store.delete("k");
      primary.mock.delayGets(200);

      const [value, elapsed] = await timed(client.get("k"));

      assert.equal(value, "v");
      assert.ok(elapsed >= 200 - TIMING_TOLERANCE_MS, `elapsed was ${elapsed}`);
      assert.equal(replica.mock.getCount(), 1);

      // A key nobody has: the miss is accepted once the primary has
      // answered it too.
      assert.equal(await client.get("absent"), null);
    } finally {
      await client.close();
      await cluster.close();
    }
  });

  it("off by default: a slow primary bounds the read", async () => {
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({
      addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }],
    });
    try {
      await client.set("k", "v");
      const { primary, replica } = cluster.ownerOf("k");
      primary.mock.delayGets(200);

      const [value, elapsed] = await timed(client.get("k"));

      assert.equal(value, "v");
      assert.ok(elapsed >= 200 - TIMING_TOLERANCE_MS, `elapsed was ${elapsed}`);
      assert.equal(replica.mock.getCount(), 0);
    } finally {
      await client.close();
      await cluster.close();
    }
  });

  it("a failed hedge leg starts the next owner at once", async () => {
    // Issue #2120: with three owners and a silent primary, the hedge to the
    // second owner fails at once (its node is gone): the third owner is
    // asked right away, not after another full interval while the primary
    // is still in flight. It used to start only once no leg was in flight,
    // so the read took two intervals.
    const threeNames = [...names, "9c1e4b7a-2d3f-4a5b-8c6d-7e8f9a0b1c2d"];
    const mocks = await Promise.all(threeNames.map(() => startMockNode()));
    const nodes = threeNames.map((name, i) => ({ name, mock: mocks[i] }));
    const discovery = await startMockDiscovery(
      nodes.map(({ name, mock }) => ({ name, address: mock.address })),
      { replication: 3 },
    );
    const hedgeAfterMs = 300;
    const client = await NanocachedClient.connect({
      addresses: [{ host: "127.0.0.1", port: discovery.port }],
      readHedgeAfterMs: hedgeAfterMs,
    });
    try {
      await client.set("k", "v");
      const owners = new HashRing(threeNames)
        .owners(Buffer.from("k"), 3)
        .map((owner) => nodes.find(({ name }) => name === owner)!);
      owners[0].mock.delayGets(2000);
      await owners[1].mock.close();
      await waitFor(() => memberConnectionClosed(client, owners[1].name), "the client to see the FIN");

      const [value, elapsed] = await timed(client.get("k"));

      assert.equal(value, "v");
      assert.equal(owners[2].mock.getCount(), 1);
      assert.ok(elapsed >= hedgeAfterMs - TIMING_TOLERANCE_MS, `elapsed was ${elapsed}`);
      assert.ok(elapsed < hedgeAfterMs * 1.5, `elapsed was ${elapsed}`);
    } finally {
      await client.close();
      await Promise.all([discovery.close(), ...mocks.map((mock) => mock.close().catch(() => {}))]);
    }
  });

  it("a dead primary fails over immediately", async () => {
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({
      addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }],
      readHedgeAfterMs: 500,
    });
    try {
      await client.set("k", "v");
      const { primary } = cluster.ownerOf("k");
      await primary.mock.close();
      await waitFor(() => memberConnectionClosed(client, primary.name), "the client to see the FIN");

      const [value, elapsed] = await timed(client.get("k"));

      assert.equal(value, "v");
      assert.ok(elapsed < 500 - TIMING_TOLERANCE_MS, `elapsed was ${elapsed}`);
    } finally {
      await client.close();
      await cluster.close().catch(() => {});
    }
  });
});

describe("NanocachedClient.stats() (observability for by-design swallows)", () => {
  const names = ["5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6", "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47"];

  async function startReplicatedCluster() {
    const [nodeA, nodeB] = await Promise.all([startMockNode(), startMockNode()]);
    const nodes = [
      { name: names[0], mock: nodeA },
      { name: names[1], mock: nodeB },
    ];
    const discovery = await startMockDiscovery(
      nodes.map(({ name, mock }) => ({ name, address: mock.address })),
      { replication: 2 },
    );

    return {
      nodes,
      discovery,
      ownerOf(key: string) {
        const ring = new HashRing(names);
        const [primary, replica] = ring.owners(Buffer.from(key), 2);
        return {
          primary: nodes.find(({ name }) => name === primary)!,
          replica: nodes.find(({ name }) => name === replica)!,
        };
      },
      close: async () => {
        await Promise.all([discovery.close(), nodeA.close(), nodeB.close()]);
      },
    };
  }

  it("starts at zero", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        assert.deepEqual(client.stats(), {
          replicaWriteFailures: 0,
          readRepairFailures: 0,
          refreshFailures: 0,
          transientRetries: 0,
        });
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("counts a swallowed replica-write failure when a replica is dead (client-side replication / fire-and-forget replica writes)", async () => {
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
    try {
      const key = "written-despite-dead-replica";
      const { primary, replica } = cluster.ownerOf(key);

      await replica.mock.close();
      await waitFor(() => memberConnectionClosed(client, replica.name), "the client to see the FIN");

      assert.equal(client.stats().replicaWriteFailures, 0);
      await client.set(key, "v");
      assert.ok(primary.mock.store.has(key));
      assert.equal(client.stats().replicaWriteFailures, 1);
    } finally {
      await client.close();
      await cluster.close().catch(() => {});
    }
  });

  it("swallows a failed owner probe without counting it (issue #43)", async () => {
    // readRepairFailures counts failed repair *write-backs* only,
    // matching the other five SDKs — a failed owner probe during the
    // repair scan is swallowed silently.
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({
      addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }],
      readRepair: true,
    });
    try {
      const key = "read-repair-swallow";
      const { replica } = cluster.ownerOf(key);

      await replica.mock.close();
      await waitFor(() => memberConnectionClosed(client, replica.name), "the client to see the FIN");

      // The primary reports a clean miss, then read repair probes the
      // (dead) replica and swallows the resulting connection failure —
      // without counting it.
      assert.equal(await client.get(key), null);
      assert.equal(client.stats().readRepairFailures, 0);
    } finally {
      await client.close();
      await cluster.close().catch(() => {});
    }
  });

  it("counts a failed repair write-back (read repair, issue #43)", async () => {
    // The write-back leg is what the counter measures — the replica's
    // value is still returned to the caller, but the background repair
    // write to the primary fails and is counted.
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({
      addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }],
      readRepair: true,
    });
    try {
      const key = "read-repair-write-back";
      const { primary, replica } = cluster.ownerOf(key);
      replica.mock.store.set(key, Buffer.from("from-replica"));
      primary.mock.answerWrongNodeOnSetOnce();

      assert.equal(client.stats().readRepairFailures, 0);
      assert.equal(await client.get(key), "from-replica");
      await waitFor(() => client.stats().readRepairFailures >= 1, "the failed repair write-back to be counted");
    } finally {
      await client.close();
      await cluster.close().catch(() => {});
    }
  });

  it("refreshes the node list when a former primary refuses the repair", async () => {
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({
      addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }],
      readRepair: true,
    });
    try {
      const { primary, replica } = cluster.ownerOf("k");
      replica.mock.store.set("k", Buffer.from("from-replica"));
      primary.mock.answerWrongNodeOnSetOnce();
      const pastTheForcedRefreshIntervalMs = 250;
      await delay(pastTheForcedRefreshIntervalMs);
      const fetches = cluster.discovery.listCount();

      assert.equal(await client.get("k"), "from-replica");
      await waitFor(() => cluster.discovery.listCount() === fetches + 1, "the refused repair to refresh the node list");
      assert.equal(client.stats().readRepairFailures, 1);
    } finally {
      await client.close();
      await cluster.close();
    }
  });

  it("does not count a refresh failure when another discovery seed answers", async () => {
    const node = await startMockNode();
    const discovery = await startMockDiscovery([{ name: names[0], address: node.address }]);
    const deadPort = unreachablePort();
    try {
      const client = await NanocachedClient.connect({
        addresses: [
          { host: "127.0.0.1", port: deadPort },
          { host: "127.0.0.1", port: discovery.port },
        ],
      });
      try {
        assert.equal(client.stats().refreshFailures, 0);
        // Forces a fresh fetchNodeList walk: the dead port fails first,
        // then discovery answers. The refresh produced a node list, so it
        // is not a refresh failure.
        await (client as any).refreshNodeList();
        assert.equal(client.stats().refreshFailures, 0);
      } finally {
        await client.close();
      }
    } finally {
      await Promise.all([discovery.close(), node.close()]);
    }
  });

  it("counts one refresh failure per refresh, not per unreachable discovery address", async () => {
    const node = await startMockNode();
    const discovery = await startMockDiscovery([{ name: names[0], address: node.address }]);
    try {
      const client = await NanocachedClient.connect({
        addresses: [
          { host: "127.0.0.1", port: discovery.port },
          { host: "127.0.0.1", port: unreachablePort() },
          { host: "127.0.0.1", port: unreachablePort() },
        ],
      });
      try {
        await discovery.close();
        assert.equal(client.stats().refreshFailures, 0);
        // Three configured addresses, none usable: one refresh, one failure.
        await (client as any).refreshNodeList();
        assert.equal(client.stats().refreshFailures, 1);
        await (client as any).refreshNodeList();
        assert.equal(client.stats().refreshFailures, 2);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("counts a swallowed refresh failure when a discovery server reports no live nodes", async () => {
    // Regression (issue #47 audit item 7): a discovery server that's up
    // but knows no live nodes is just as unusable for a refresh as one
    // that's unreachable, and must be counted the same way.
    const node = await startMockNode();
    const discovery = await startMockDiscovery([{ name: names[0], address: node.address }]);
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }] });
      try {
        assert.equal(client.stats().refreshFailures, 0);
        discovery.setNodes([]);
        // Forces a fresh fetchNodeList walk against the now-empty
        // discovery response.
        await (client as any).refreshNodeList();
        assert.equal(client.stats().refreshFailures, 1);
      } finally {
        await client.close();
      }
    } finally {
      await Promise.all([discovery.close(), node.close()]);
    }
  });

  it("does not let a programming error from a replica leg clobber an already-successful primary write", async () => {
    const cluster = await startReplicatedCluster();
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
    try {
      const key = "boom-key";
      const { replica } = cluster.ownerOf(key);

      // Establish real connections to both owners first...
      await client.set(key, "v");
      // ...then stub the replica's own connection to simulate a bug in
      // this SDK's own code, e.g. a TypeError from a bad internal call —
      // this must NOT be swallowed the same way a dead replica is (it
      // isn't counted in replicaWriteFailures below), but it also must
      // not be allowed to discard an already-successful primary write:
      // the write completed, so set() must resolve, not reject.
      const replicaConnection = (client as any).target.members.get(replica.name).connection;
      mock.method(replicaConnection, "set", () => {
        throw new TypeError("injected programming bug");
      });

      await client.set(key, "v2");
      assert.equal(client.stats().replicaWriteFailures, 0, "a programming error must not be counted as a swallow");
      assert.equal(await client.get(key), "v2", "the primary's successful write must still have taken effect");
    } finally {
      await client.close();
      await cluster.close().catch(() => {});
    }
  });
});

describe("NanocachedClient against a discovery-fronted cluster", () => {
  async function startCluster(): Promise<{
    nodes: Array<{ name: string; mock: MockNode }>;
    discovery: Awaited<ReturnType<typeof startMockDiscovery>>;
    close(): Promise<void>;
  }> {
    const [nodeA, nodeB] = await Promise.all([startMockNode(), startMockNode()]);
    // UUID-shaped names, matching what real nodes register with (see
    // Node identity decoupled from address) — FNV-1a spreads these across the ring, where
    // near-identical short names like "node-a"/"node-b" would collapse
    // into one narrow band and route every key to a single node.
    const nodes = [
      { name: "5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6", mock: nodeA },
      { name: "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47", mock: nodeB },
    ];
    const discovery = await startMockDiscovery(nodes.map(({ name, mock }) => ({ name, address: mock.address })));

    return {
      nodes,
      discovery,
      close: async () => {
        await Promise.all([discovery.close(), nodeA.close(), nodeB.close()]);
      },
    };
  }

  it("routes keys across the cluster and reads its own writes", async () => {
    const cluster = await startCluster();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
      try {
        assert.equal(client.nodeUrls.length, 2);

        const keys = Array.from({ length: 50 }, (_, i) => `key-${i}`);
        await Promise.all(keys.map((key) => client.set(key, `value of ${key}`)));
        for (const key of keys) {
          assert.equal(await client.get(key), `value of ${key}`);
        }

        // With 50 keys over 2 nodes, both stores must have received some —
        // and between them, all of them.
        const [a, b] = cluster.nodes.map(({ mock }) => mock.store.size);
        assert.equal(a + b, keys.length);
        assert.ok(a > 0 && b > 0, `keys were not spread across nodes (${a}/${b})`);
      } finally {
        await client.close();
      }
    } finally {
      await cluster.close();
    }
  });

  it("agrees with the shared hash ring about which node owns a key", async () => {
    const cluster = await startCluster();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
      try {
        const ring = new HashRing(cluster.nodes.map(({ name }) => name));

        for (let i = 0; i < 20; i++) {
          const key = `key-${i}`;
          await client.set(key, "v");
          const owner = cluster.nodes.find(({ name }) => name === ring.route(Buffer.from(key)));
          assert.ok(owner?.mock.store.has(key), `${key} did not land on ${ring.route(Buffer.from(key))}`);
        }
      } finally {
        await client.close();
      }
    } finally {
      await cluster.close();
    }
  });

  it("retries once through a node-list refresh when a node answers W", async () => {
    const cluster = await startCluster();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
      try {
        const key = "some-key";
        const ring = new HashRing(cluster.nodes.map(({ name }) => name));
        const owner = cluster.nodes.find(({ name }) => name === ring.route(Buffer.from(key)))!;

        await client.set(key, "v");

        owner.mock.answerWrongNodeOnce();
        assert.equal(await client.get(key), "v");
      } finally {
        await client.close();
      }
    } finally {
      await cluster.close();
    }
  });

  it("propagates WrongNodeError when a node still answers W after a refresh", async () => {
    const cluster = await startCluster();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
      try {
        const key = "some-key";
        const ring = new HashRing(cluster.nodes.map(({ name }) => name));
        const owner = cluster.nodes.find(({ name }) => name === ring.route(Buffer.from(key)))!;

        owner.mock.answerWrongNodeOnce();
        owner.mock.answerWrongNodeOnce();
        await assert.rejects(client.get(key), WrongNodeError);
      } finally {
        await client.close();
      }
    } finally {
      await cluster.close();
    }
  });

  it("refuses to start against a cluster with no live nodes", async () => {
    const discovery = await startMockDiscovery([]);
    try {
      await assert.rejects(
        NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }] }),
        /no live nodes/,
      );
    } finally {
      await discovery.close();
    }
  });
});

describe("NanocachedClient response tags (echoed response tags)", () => {
  it("negotiates tags and round-trips pipelined requests", async () => {
    const node = await startMockNode({ supportTags: true });
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await Promise.all(Array.from({ length: 20 }, (_, i) => client.set(`key-${i}`, `value-${i}`, i)));
        const values = await Promise.all(Array.from({ length: 20 }, (_, i) => client.get(`key-${i}`)));
        values.forEach((value, i) => assert.equal(value, `value-${i}`));

        assert.equal(await client.delete("key-0"), true);
        assert.equal(await client.delete("key-0"), false);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("a desynced stream is caught by the tag check before any caller sees wrong data", async () => {
    // The exact misdelivery request pipelining left open: the server (as a stand-in
    // for any off-by-one stream corruption) never answers the first GET,
    // so the second GET's response arrives at the first GET's pending
    // slot. Without tags the first caller would receive the second's
    // value as a plausible, exception-free wrong answer; the tag check
    // must poison the connection before either caller sees anything.
    const node = await startMockNode({ supportTags: true });
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.set("k", "v");

        node.swallowGetOnce();
        const first = client.get("a");
        const second = client.get("k");
        await assert.rejects(first, /desynced/);
        await assert.rejects(second, /desynced/);

        // The poisoned connection redials transparently on next use.
        assert.equal(await client.get("k"), "v");
        assert.equal(node.connectionCount(), 2);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("a response echoing the wrong tag poisons the connection", async () => {
    const node = await startMockNode({ supportTags: true });
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        node.answerWrongTagOnce();
        await assert.rejects(client.get("k"), /desynced/);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("falls back to the untagged protocol against a pre-0019 server", async () => {
    // An old server treats any extended `A` (with `T`, or `T R` —
    // retryable-error status, issue #125) as a parse error and closes
    // without replying; the client must redial down to the plain form
    // and run untagged — transparently, with the same results.
    const node = await startMockNode({ closeOnExtendedAuth: true });
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.set("k", "v");
        assert.equal(await client.get("k"), "v");
        // Three dials: the `A ... T R` probe and the `A ... T` fallback
        // the server slammed shut in turn, then the plain fallback that
        // stuck.
        assert.equal(node.connectionCount(), 3);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });
});

describe("NanocachedClient retryable-error status (issue #125)", () => {
  it("probes with A <len> T R, recorded by the mock", async () => {
    const node = await startMockNode({ supportTags: true });
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        assert.equal(node.lastAuthHeader(), "A 1 T R");
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("sends the one-byte placeholder for an empty authSecret, not the malformed A 0", async () => {
    const node = await startMockNode({ supportTags: true });
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }], authSecret: "" });
      try {
        assert.equal(node.lastAuthHeader(), "A 1 T R");
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("falls back to A <len> T against a server that understands tags but predates R", async () => {
    // The middle stage of the three-stage probe (A <len> T R -> A <len> T
    // -> A <len>): a server that predates R treats the fuller extended
    // form as a parse error and closes without replying.
    const node = await startMockNode({ supportTags: true, closeOnRetryableAuth: true });
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.set("k", "v");
        assert.equal(await client.get("k"), "v");
        // Two dials: the `A ... T R` probe the server slammed shut, then
        // the `A ... T` fallback that stuck.
        assert.equal(node.connectionCount(), 2);
        assert.equal(node.lastAuthHeader(), "A 1 T");
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("R once then success: transparently retries, no new connection, transientRetries == 1", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.set("k", "v");
        node.answerRetryableTimes(1);

        const start = Date.now();
        assert.equal(await client.get("k"), "v");
        // Bounded retry sleeps 50ms before the first retry.
        assert.ok(Date.now() - start >= 45, "expected the 50ms pre-retry delay to have elapsed");

        // Two G requests reached the mock (the R'd attempt and the retry
        // that succeeded), but only one connection was ever dialed.
        assert.equal(node.getCount(), 2);
        assert.equal(node.connectionCount(), 1);
        assert.equal(client.stats().transientRetries, 1);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("R three times: raises RetryableError without poisoning the connection; transientRetries == 3", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.set("k", "v");
        node.answerRetryableTimes(3);

        await assert.rejects(client.get("k"), RetryableError);

        // The connection stays open and usable for a following op —
        // no teardown, no reconnect/refresh path.
        assert.equal(node.connectionCount(), 1);
        assert.equal(await client.get("k"), "v");
        assert.equal(client.stats().transientRetries, 3);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("tagged mode: a retried R pairs with the right in-flight request among pipelined ops", async () => {
    const node = await startMockNode({ supportTags: true });
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.set("a", "value-a");
        await client.set("b", "value-b");

        // Only the first of the two pipelined GETs the mock receives is
        // answered R; the client must retry exactly that one (with a
        // fresh tag) without disturbing the other in-flight request.
        node.answerRetryableTimes(1);
        const [a, b] = await Promise.all([client.get("a"), client.get("b")]);
        assert.equal(a, "value-a");
        assert.equal(b, "value-b");

        assert.equal(node.connectionCount(), 1);
        assert.equal(client.stats().transientRetries, 1);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("works via SDK proxy mode (viaProxy) too", async () => {
    const proxy = await startMockNode();
    const discovery = await startMockDiscovery([]);
    discovery.setProxies([{ name: "proxy-1", address: proxy.address }]);
    try {
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: discovery.port }],
        viaProxy: true,
      });
      try {
        await client.set("k", "v");
        proxy.answerRetryableTimes(1);
        assert.equal(await client.get("k"), "v");
        assert.equal(proxy.connectionCount(), 1);
        assert.equal(client.stats().transientRetries, 1);
      } finally {
        await client.close();
      }
    } finally {
      await Promise.all([discovery.close(), proxy.close()]);
    }
  });
});

describe("NanocachedClient tolerant bootstrap (issue #67)", () => {
  // Issue #67: connect() must tolerate a node that discovery still lists
  // but that can't be reached (dead, not yet evicted), the way steady-state
  // requests already do — and fail only when no node is reachable.
  const names = ["5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6", "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47"];

  function ownerNames(key: string): string[] {
    return new HashRing(names).owners(Buffer.from(key), 2);
  }

  function keyWithPrimary(name: string): string {
    for (let i = 0; i < 1000; i++) {
      const key = `key-${i}`;
      if (ownerNames(key)[0] === name) return key;
    }
    throw new Error(`no key routes to ${name}`);
  }

  /** `revive`: the test later starts a mock node on a dead node's port,
   * so that port has to be bindable — `revivablePort()`, outside the range
   * concurrent mocks bind in (a released ephemeral port was taken by one
   * once, and the dial reached a live discovery mock). Otherwise a dead
   * node gets a port nothing listens on, ever. */
  async function startCluster(dead: Set<string>, { revive = false } = {}) {
    const nodes = new Map<string, MockNode>();
    const entries: Array<{ name: string; address: string }> = [];
    for (const name of names) {
      if (dead.has(name)) {
        const port = revive ? await revivablePort() : unreachablePort();
        entries.push({ name, address: `127.0.0.1:${port}` });
      } else {
        const node = await startMockNode();
        nodes.set(name, node);
        entries.push({ name, address: node.address });
      }
    }
    const discovery = await startMockDiscovery(entries, { replication: 2 });
    return {
      nodes,
      discovery,
      close: async () => {
        await Promise.all([discovery.close(), ...[...nodes.values()].map((node) => node.close())]);
      },
    };
  }

  it("connect() succeeds with one unreachable node", async () => {
    const [dead, live] = names;
    const cluster = await startCluster(new Set([dead]));
    try {
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }],
        reconnectCooldownMs: 50,
      });
      try {
        assert.equal(client.replication, 2);
        assert.equal((client as any).target.members.get(dead).connection, null);
        assert.ok((client as any).target.members.get(live).connection !== null);

        // A key whose primary is alive: the write lands, the dead replica
        // leg is swallowed and counted, the read hits.
        const key = keyWithPrimary(live);
        await client.set(key, "v");
        assert.equal(await client.get(key), "v");
        assert.equal(client.stats().replicaWriteFailures, 1);

        // A key whose primary is the dead node: the read fails over to the
        // live replica right away — well under the 5s dial timeout,
        // whether or not the reconnect cooldown for the dead address is
        // still armed (an ECONNREFUSED dial fails fast either way).
        const other = keyWithPrimary(dead);
        cluster.nodes.get(live)!.store.set(other, Buffer.from("replica copy"));
        const start = Date.now();
        assert.equal(await client.get(other), "replica copy");
        assert.ok(Date.now() - start < 500, "fallback to the live replica was not fast");
      } finally {
        await client.close();
      }
    } finally {
      await cluster.close();
    }
  });

  it("connect() fails only when every listed node is unreachable", async () => {
    const cluster = await startCluster(new Set(names));
    try {
      await assert.rejects(NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] }));
    } finally {
      await cluster.close();
    }
  });

  it("redials an unreachable node once the cooldown has passed", async () => {
    const [dead] = names;
    const cluster = await startCluster(new Set([dead]), { revive: true });
    try {
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }],
        reconnectCooldownMs: 50,
      });
      try {
        // Bring the "dead" node up on the address discovery listed.
        const deadAddress: string = (client as any).target.members.get(dead).address;
        const port = Number(deadAddress.split(":")[1]);
        const revived = await startMockNode({ port });
        cluster.nodes.set(dead, revived);
        await delay(100);

        const key = keyWithPrimary(dead);
        await client.set(key, "v");
        assert.ok(revived.store.has(key));
        assert.ok((client as any).target.members.get(dead).connection !== null);
      } finally {
        await client.close();
      }
    } finally {
      await cluster.close();
    }
  });

  it("refresh purges cooldowns for departed addresses (#96)", async () => {
    // A node that leaves the cluster must not leave its per-address
    // reconnect-cooldown entry behind — in a churny deployment (a fresh
    // IP:port per restart) those would accumulate unboundedly.
    const [dead, live] = names;
    const cluster = await startCluster(new Set([dead]));
    try {
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }],
        reconnectCooldownMs: 60_000,
      });
      try {
        const deadAddress: string = (client as any).target.members.get(dead).address;
        const cooldowns: Map<string, unknown> = (client as any).reconnectCooldowns;
        // The unreachable node armed its cooldown at bootstrap.
        assert.ok(cooldowns.has(deadAddress), "no cooldown armed for the unreachable node");

        // Discovery drops the dead node; the refresh must purge its cooldown
        // alongside its member entry.
        cluster.discovery.setNodes([{ name: live, address: cluster.nodes.get(live)!.address }]);
        await (client as any).refreshNodeList();

        assert.ok(!(client as any).target.members.has(dead), "departed node still in members");
        assert.ok(!cooldowns.has(deadAddress), "cooldown for departed address was not purged");
      } finally {
        await client.close();
      }
    } finally {
      await cluster.close();
    }
  });
});

describe("NanocachedClient dedupes discovery's duplicated node names (issue #461)", () => {
  // #461: issue #360's writeup claimed this SDK was "structurally immune"
  // to a discovery roster listing the same node name more than once,
  // because `members` is a name-keyed Map. That claim was wrong: connect()
  // dialed every *raw* occurrence of a duplicated name (a wasted, racy
  // double-dial of the same node), and the ring was built straight from
  // that raw, undeduped list — inflating the duplicated name's effective
  // share of the ring exactly like issue #328/#360 (server/Python/Go).
  const names = ["5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6", "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47"];

  it("connect() dials a duplicated name once, and the ring/members are deduped", async () => {
    const [nodeA, nodeB] = await Promise.all([startMockNode(), startMockNode()]);
    try {
      const discovery = await startMockDiscovery([
        { name: names[0], address: nodeA.address },
        { name: names[0], address: nodeA.address },
        { name: names[1], address: nodeB.address },
      ]);
      try {
        const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }] });
        try {
          // Only one connection to nodeA, despite discovery listing its
          // name twice — the second occurrence must not be dialed at all.
          assert.equal(nodeA.connectionCount(), 1);
          assert.equal(nodeB.connectionCount(), 1);

          const members: Map<string, unknown> = (client as any).target.members;
          assert.deepEqual(new Set(members.keys()), new Set(names));

          const ring = (client as any).target.ring;
          for (let replicas = 0; replicas <= 3; replicas++) {
            const owners: string[] = ring.owners(Buffer.from("some-key"), replicas);
            assert.equal(new Set(owners).size, owners.length, `replicas=${replicas}: duplicate in ${String(owners)}`);
          }
        } finally {
          await client.close();
        }
      } finally {
        await discovery.close();
      }
    } finally {
      await Promise.all([nodeA.close(), nodeB.close()]);
    }
  });

  it("refresh keeps the live connection when discovery repeats a node name", async () => {
    // Mirrors Go's TestRefreshKeepsTheLiveConnectionWhenDiscoveryRepeatsANodeName
    // (issue #389): before this fix, a duplicated *newly discovered* name's
    // second occurrence in refreshNodeList's `newNodes` construction would
    // get dialed and installed too, silently overwriting (orphaning,
    // leaking) whichever connection — old or freshly dialed — the first
    // occurrence had just installed.
    const [nodeA, nodeB] = await Promise.all([startMockNode(), startMockNode()]);
    try {
      const discovery = await startMockDiscovery([{ name: names[0], address: nodeA.address }]);
      try {
        const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }] });
        try {
          const before = (client as any).target.members.get(names[0]).connection;
          assert.ok(before !== null);

          // Discovery now hands back the same (already-live) node name
          // twice, alongside a brand-new second node.
          discovery.setNodes([
            { name: names[0], address: nodeA.address },
            { name: names[0], address: nodeA.address },
            { name: names[1], address: nodeB.address },
          ]);
          await (client as any).refreshNodeList();

          const after = (client as any).target.members.get(names[0]).connection;
          assert.equal(before, after, "a repeated node name replaced the live connection instead of being deduped");
          assert.equal(nodeA.connectionCount(), 1, "the already-live node was redialed");

          const members: Map<string, unknown> = (client as any).target.members;
          assert.deepEqual(new Set(members.keys()), new Set(names));
        } finally {
          await client.close();
        }
      } finally {
        await discovery.close();
      }
    } finally {
      await Promise.all([nodeA.close(), nodeB.close()]);
    }
  });
});

describe("NanocachedClient namespaces (first-class namespaces, issue #105)", () => {
  it("round-trips get/getBytes/set/delete through a namespace handle", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        const users = client.namespace("users");
        await users.set("alice", "hello", 60);
        assert.equal(await users.get("alice"), "hello");
        assert.deepEqual(await users.getBytes("alice"), Buffer.from("hello"));
        assert.equal(node.lastSetTtl(), 60);

        assert.equal(await users.delete("alice"), true);
        assert.equal(await users.get("alice"), null);
        assert.equal(await users.delete("alice"), false);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("isolates the same key name across the default namespace and two named ones", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        const users = client.namespace("users");
        const orders = client.namespace("orders");

        await client.set("k", "default value");
        await users.set("k", "users value");
        await orders.set("k", "orders value");

        assert.equal(await client.get("k"), "default value");
        assert.equal(await users.get("k"), "users value");
        assert.equal(await orders.get("k"), "orders value");

        // Three genuinely independent entries on the wire, not one key
        // getting overwritten three times.
        assert.equal(node.store.get("k")?.toString("utf8"), "default value");
        assert.equal(node.namespacedStore("users").get("k")?.toString("utf8"), "users value");
        assert.equal(node.namespacedStore("orders").get("k")?.toString("utf8"), "orders value");
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it('namespace("") is not rejected and behaves exactly like the root client, using legacy frames', async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        const root = client.namespace("");
        assert.deepEqual(root.namespace, Buffer.alloc(0));

        await root.set("k", "v");
        assert.equal(node.lastCommand(), "S", "the empty namespace must send the legacy S frame, not s");
        assert.equal(await client.get("k"), "v", 'namespace("") shares storage with the root client');

        assert.equal(await root.get("k"), "v");
        assert.equal(node.lastCommand(), "G", "the empty namespace must send the legacy G frame, not g");

        assert.equal(await root.delete("k"), true);
        assert.equal(node.lastCommand(), "D", "the empty namespace must send the legacy D frame, not d");
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("a non-empty namespace sends the lowercase g/s/d frames", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        const users = client.namespace("users");

        await users.set("k", "v");
        assert.equal(node.lastCommand(), "s");

        await users.get("k");
        assert.equal(node.lastCommand(), "g");

        await users.delete("k");
        assert.equal(node.lastCommand(), "d");
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("accepts a raw-bytes namespace, not just a string, and encodes a string namespace as UTF-8", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        const byString = client.namespace("日本");
        await byString.set("k", "v");

        const byBytes = client.namespace(Buffer.from("日本", "utf8"));
        assert.equal(await byBytes.get("k"), "v", "a string namespace and its UTF-8 encoding must address the same namespace");
        assert.deepEqual(byBytes.namespace, Buffer.from("日本", "utf8"));
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("a namespace handle is invalid once the client is closed, exactly like the client itself", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      const users = client.namespace("users");
      await client.close();

      await assert.rejects(users.get("k"), AlreadyClosedError);
      await assert.rejects(users.getBytes("k"), AlreadyClosedError);
      await assert.rejects(users.set("k", "v"), AlreadyClosedError);
      await assert.rejects(users.delete("k"), AlreadyClosedError);
    } finally {
      await node.close();
    }
  });

  it("routes a namespaced key by (namespace, key), agreeing with the shared hash ring", async () => {
    const [nodeA, nodeB] = await Promise.all([startMockNode(), startMockNode()]);
    const names = ["5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6", "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47"];
    const nodes = [
      { name: names[0], mock: nodeA },
      { name: names[1], mock: nodeB },
    ];
    const discovery = await startMockDiscovery(nodes.map(({ name, mock }) => ({ name, address: mock.address })));
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }] });
      try {
        const users = client.namespace("users");
        const ring = new HashRing(names);
        const key = "alpha";

        await users.set(key, "v");

        // Discovery's default replication is 1 (mockServers.ts), so
        // exactly one of the two nodes should hold the write — whichever
        // one the ring picks as the (namespace, key) primary.
        const namespacedOwner = ring.route(Buffer.from(key), Buffer.from("users"));
        const other = nodes.find(({ name }) => name !== namespacedOwner)!;
        const owner = nodes.find(({ name }) => name === namespacedOwner)!;
        assert.ok(owner.mock.namespacedStore("users").has(key), `${key} did not land on ${namespacedOwner} in namespace "users"`);
        assert.ok(!other.mock.namespacedStore("users").has(key), `${key} unexpectedly landed on the non-owner ${other.name}`);
      } finally {
        await client.close();
      }
    } finally {
      await Promise.all([discovery.close(), nodeA.close(), nodeB.close()]);
    }
  });

  it("W refresh-and-retry on a namespaced key routes by (namespace, key)", async () => {
    const [nodeA, nodeB] = await Promise.all([startMockNode(), startMockNode()]);
    const names = ["5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6", "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47"];
    const nodes = [
      { name: names[0], mock: nodeA },
      { name: names[1], mock: nodeB },
    ];
    const discovery = await startMockDiscovery(nodes.map(({ name, mock }) => ({ name, address: mock.address })));
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }] });
      try {
        const users = client.namespace("users");
        const key = "alpha";
        const ring = new HashRing(names);
        const owner = nodes.find(({ name }) => name === ring.route(Buffer.from(key), Buffer.from("users")))!;

        await users.set(key, "v");

        owner.mock.answerWrongNodeOnce();
        assert.equal(await users.get(key), "v");
      } finally {
        await client.close();
      }
    } finally {
      await Promise.all([discovery.close(), nodeA.close(), nodeB.close()]);
    }
  });

  it("clear() empties one namespace, leaving the default namespace and other namespaces untouched", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        const users = client.namespace("users");
        const orders = client.namespace("orders");

        await client.set("k", "default value");
        await users.set("k", "users value");
        await orders.set("k", "orders value");

        await users.clear();
        assert.equal(node.lastCommand(), "c", "clear() must send the lowercase c frame");

        assert.equal(await users.get("k"), null, "the cleared namespace must be empty");
        assert.equal(await client.get("k"), "default value", "the default namespace must survive");
        assert.equal(await orders.get("k"), "orders value", "the other namespace must survive");
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it('namespace("").clear() clears the default namespace (c 0), same as clearAll\'s default-namespace half', async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.set("k", "v");
        await client.namespace("").clear();
        assert.equal(await client.get("k"), null);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("clearAll() empties every namespace, including the default one", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        const users = client.namespace("users");
        await client.set("k", "default value");
        await users.set("k", "users value");

        await client.clearAll();

        assert.equal(await client.get("k"), null);
        assert.equal(await users.get("k"), null);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("clear()/clearAll() raise AlreadyClosedError after close()", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      const users = client.namespace("users");
      await client.close();

      await assert.rejects(users.clear(), AlreadyClosedError);
      await assert.rejects(client.clearAll(), AlreadyClosedError);
    } finally {
      await node.close();
    }
  });

  it("sends the clear to the single node in standalone mode", async () => {
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.set("k", "v");
        await client.clearAll();
        assert.equal(node.clearCount(), 1);
        assert.equal(await client.get("k"), null);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });
});

describe("NanocachedClient clear/clearAll fan-out (issue #106)", () => {
  const names = [
    "5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6",
    "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47",
    "b2e6a1c4-3f9d-4a7b-8e5c-1d0f6a2b9c3e",
  ];

  async function startCluster() {
    const mocks = await Promise.all([startMockNode(), startMockNode(), startMockNode()]);
    const nodes = names.map((name, i) => ({ name, mock: mocks[i] }));
    const discovery = await startMockDiscovery(nodes.map(({ name, mock }) => ({ name, address: mock.address })));
    return {
      nodes,
      discovery,
      close: async () => {
        await Promise.all([discovery.close(), ...mocks.map((m) => m.close())]);
      },
    };
  }

  it("setMany retries only the legs that failed", async () => {
    // One owner closes the connection on every `o`. The keys whose
    // primary it is are retried after a refresh — but only to it: the
    // owners that acknowledged those keys as replicas in the first pass
    // used to be sent them a second time.
    // Three nodes at R=2 (the describe's own cluster runs at R=1, where
    // there are no replica legs to re-send).
    const mocks = await Promise.all([startMockNode(), startMockNode(), startMockNode()]);
    const nodes = names.map((name, i) => ({ name, mock: mocks[i] }));
    const discovery = await startMockDiscovery(
      nodes.map(({ name, mock }) => ({ name, address: mock.address })),
      { replication: 2 },
    );
    const cluster = {
      nodes,
      discovery,
      close: async () => {
        await Promise.all([discovery.close(), ...mocks.map((m) => m.close())]);
      },
    };
    try {
      const ring = new HashRing(names);
      const bad = cluster.nodes[2];
      bad.mock.failAllMultiSets();
      const keys: string[] = [];
      for (let i = 0; keys.length < 12; i++) {
        const key = `leg-${i}`;
        const primary = ring.owners(Buffer.from(key), 1)[0];
        const sameSoFar = keys.filter((k) => ring.owners(Buffer.from(k), 1)[0] === primary).length;
        if (sameSoFar < 4) keys.push(key);
      }
      const values = Object.fromEntries(keys.map((key) => [key, `v-${key}`]));
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
      try {
        // The bad owner never answered `W` — it was unreachable — so this
        // is a connection failure, not a wrong-node answer, carrying the
        // keys whose primary did store them.
        await assert.rejects(client.setMany(values), (error: unknown) => {
          assert.ok(error instanceof PartialConnectionLostError, `want PartialConnectionLostError, got ${String(error)}`);
          assert.ok(!(error instanceof WrongNodeError));
          assert.match(error.message, /could not reach the primary of 4 of 12 keys/);
          const storedByOthers = keys.filter((key) => ring.owners(Buffer.from(key), 1)[0] !== bad.name).sort();
          assert.deepEqual([...(error.partialValues as string[])].sort(), storedByOthers);
          return true;
        });
        // R=2 over three nodes: every key has one primary and one
        // replica. Each good owner sees exactly one frame (its primary
        // and replica keys of the first pass) — nothing is sent to it
        // again; the bad one sees its first-pass frame and then the
        // retry of its four primary keys only.
        for (const { name, mock } of cluster.nodes.slice(0, 2)) {
          const counts = mock.multiSetKeyCounts();
          assert.equal(counts.length, 1, `${name} must see one frame, saw ${JSON.stringify(counts)}`);
          assert.ok(counts[0] >= 4, `${name} holds at least its four primary keys`);
        }
        const badCounts = bad.mock.multiSetKeyCounts();
        assert.equal(badCounts.length, 2, `the failing owner sees the first pass and the retry: ${JSON.stringify(badCounts)}`);
        assert.equal(badCounts[1], 4, "the retry carries only its four primary keys");
        const sent = cluster.nodes.map(({ mock }) => mock.multiSetKeyCounts()[0]).reduce((a, b) => a + b, 0);
        assert.equal(sent, 24, "the first pass sends each key to its two owners once");
      } finally {
        await client.close();
      }
    } finally {
      await cluster.close();
    }
  });

  it("fans a namespaced clear out to every node in the cluster, not just the key's owners", async () => {
    const cluster = await startCluster();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
      try {
        await client.namespace("users").clear();
        for (const { name, mock } of cluster.nodes) {
          assert.equal(mock.clearCount(), 1, `${name} did not receive the clear`);
        }
      } finally {
        await client.close();
      }
    } finally {
      await cluster.close();
    }
  });

  it("fans clearAll() out to every node in the cluster", async () => {
    const cluster = await startCluster();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
      try {
        await client.clearAll();
        for (const { name, mock } of cluster.nodes) {
          assert.equal(mock.clearCount(), 1, `${name} did not receive the flush`);
        }
      } finally {
        await client.close();
      }
    } finally {
      await cluster.close();
    }
  });

  it("one node failing the first pass still succeeds once the refresh-and-retry reaches it", async () => {
    const cluster = await startCluster();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
      try {
        const flaky = cluster.nodes[0].mock;
        flaky.failClearOnce();

        await client.clearAll();

        // The first pass failed on `flaky` (connection destroyed instead
        // of acked); the retry re-sends to *every* node of the refreshed
        // list (per issue #106's spec), not just the one that failed, so
        // every node — including the two that already succeeded — ends
        // up with 2 clear attempts, and the whole call still succeeds.
        for (const { name, mock } of cluster.nodes) {
          assert.equal(mock.clearCount(), 2, `${name} did not see both the first pass and the retry`);
        }
      } finally {
        await client.close();
      }
    } finally {
      await cluster.close();
    }
  });

  it("a node that keeps failing raises an error naming it, after the one retry", async () => {
    const cluster = await startCluster();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
      try {
        const stubborn = cluster.nodes[0].mock;
        // Fails both the first pass and the retry after the forced refresh.
        stubborn.failClearOnce();
        stubborn.failClearOnce();

        await assert.rejects(client.clearAll(), (error: unknown) => {
          assert.ok(error instanceof NanocachedError);
          assert.match(error.message, /clear failed on node\(s\)/);
          assert.match(error.message, new RegExp(names[0]));
          return true;
        });
      } finally {
        await client.close();
      }
    } finally {
      await cluster.close();
    }
  });

  it("never silently succeeds on a partial clear — the other nodes were cleared but the call still throws", async () => {
    const cluster = await startCluster();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: cluster.discovery.port }] });
      try {
        for (const { mock } of cluster.nodes) mock.namespacedStore("users").set("k", Buffer.from("v"));

        const stubborn = cluster.nodes[0].mock;
        stubborn.failClearOnce();
        stubborn.failClearOnce();

        await assert.rejects(client.namespace("users").clear());

        // The other two nodes' namespace was still genuinely cleared —
        // the failure is reported, not swallowed, even though most of
        // the cluster did clear.
        const healthy = cluster.nodes.slice(1);
        for (const { mock } of healthy) {
          assert.equal(mock.namespacedStore("users").has("k"), false);
        }
      } finally {
        await client.close();
      }
    } finally {
      await cluster.close();
    }
  });
});

describe("NanocachedClient SDK proxy mode (issue #122, viaProxy)", () => {
  // A proxy is just a MockNode from the wire's point of view (see
  // via-proxy-spec.md: "A proxy looks exactly like a single node that
  // owns every key") — registered with the mock discovery's separate
  // `setProxies` roster instead of `setNodes`.
  function proxyAddressOf(client: NanocachedClient): string {
    return (client as any).target.address;
  }

  it("routes every op to the proxy discovery hands back, and never touches the node list", async () => {
    const [proxy, node] = await Promise.all([startMockNode(), startMockNode()]);
    const discovery = await startMockDiscovery([{ name: "some-node", address: node.address }]);
    discovery.setProxies([{ name: "proxy-1", address: proxy.address }]);
    try {
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: discovery.port }],
        viaProxy: true,
      });
      try {
        assert.equal(proxyAddressOf(client), proxy.address);

        await client.set("k", "v");
        assert.equal(await client.get("k"), "v");
        assert.equal(await client.delete("k"), true);
        await client.namespace("ns").set("nk", "nv");
        assert.equal(await client.namespace("ns").get("nk"), "nv");
        await client.clearAll();

        // Never dialed the node list at all — proxy mode fetches `Q`,
        // never `L`, and never opens a connection to a "node" address.
        assert.equal(discovery.listCount(), 0);
        assert.ok(discovery.listProxiesCount() >= 1);
        assert.equal(node.connectionCount(), 0);
        assert.equal(proxy.connectionCount(), 1);
      } finally {
        await client.close();
      }
    } finally {
      await Promise.all([discovery.close(), proxy.close(), node.close()]);
    }
  });

  it("spreads a fleet of fresh clients across every registered proxy", async () => {
    const [proxyA, proxyB] = await Promise.all([startMockNode(), startMockNode()]);
    const discovery = await startMockDiscovery([]);
    discovery.setProxies([
      { name: "proxy-a", address: proxyA.address },
      { name: "proxy-b", address: proxyB.address },
    ]);
    try {
      const clients = await Promise.all(
        Array.from({ length: 20 }, () =>
          NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }], viaProxy: true }),
        ),
      );
      try {
        assert.ok(proxyA.connectionCount() > 0, "proxy A was never picked");
        assert.ok(proxyB.connectionCount() > 0, "proxy B was never picked");
        assert.equal(proxyA.connectionCount() + proxyB.connectionCount(), 20);
      } finally {
        for (const client of clients) void client.close();
      }
    } finally {
      await Promise.all([discovery.close(), proxyA.close(), proxyB.close()]);
    }
  });

  it("fails over to the reachable proxy when the other one is down", async () => {
    const live = await startMockNode();
    const deadPort = unreachablePort();
    const discovery = await startMockDiscovery([]);
    discovery.setProxies([
      { name: "proxy-dead", address: `127.0.0.1:${deadPort}` },
      { name: "proxy-live", address: live.address },
    ]);
    try {
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: discovery.port }],
        viaProxy: true,
      });
      try {
        assert.equal(proxyAddressOf(client), live.address);
        await client.set("k", "v");
        assert.equal(await client.get("k"), "v");
      } finally {
        await client.close();
      }
    } finally {
      await Promise.all([discovery.close(), live.close()]);
    }
  });

  it("falls through a discovery seed still in its startup grace to the next seed's Q", async () => {
    const proxy = await startMockNode();
    const [warming, healthy] = await Promise.all([startMockDiscovery([]), startMockDiscovery([])]);
    warming.setWarmingUp(true);
    healthy.setProxies([{ name: "proxy-1", address: proxy.address }]);
    try {
      const client = await NanocachedClient.connect({
        addresses: [
          { host: "127.0.0.1", port: warming.port },
          { host: "127.0.0.1", port: healthy.port },
        ],
        viaProxy: true,
      });
      try {
        assert.equal(proxyAddressOf(client), proxy.address);
        assert.equal(await client.get("missing"), null);
      } finally {
        await client.close();
      }
    } finally {
      await Promise.all([warming.close(), healthy.close(), proxy.close()]);
    }
  });

  it("rejects connect with the dial error when every registered proxy is unreachable", async () => {
    const [deadPortA, deadPortB] = [unreachablePort(), unreachablePort()];
    const discovery = await startMockDiscovery([]);
    discovery.setProxies([
      { name: "proxy-a", address: `127.0.0.1:${deadPortA}` },
      { name: "proxy-b", address: `127.0.0.1:${deadPortB}` },
    ]);
    try {
      await assert.rejects(
        NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }], viaProxy: true }),
        (error: unknown) =>
          error instanceof ConnectionLostError &&
          error.requestWasSent === false &&
          typeof (error.cause as NodeJS.ErrnoException).code === "string",
      );
    } finally {
      await discovery.close();
    }
  });

  it("rejects connect once every proxy in the first roster is unreachable, without asking the next discovery address (issue #2199)", async () => {
    const live = await startMockNode();
    const [first, second] = await Promise.all([startMockDiscovery([]), startMockDiscovery([])]);
    first.setProxies([
      { name: "proxy-a", address: `127.0.0.1:${unreachablePort()}` },
      { name: "proxy-b", address: `127.0.0.1:${unreachablePort()}` },
    ]);
    second.setProxies([{ name: "proxy-live", address: live.address }]);
    try {
      await assert.rejects(
        NanocachedClient.connect({
          addresses: [
            { host: "127.0.0.1", port: first.port },
            { host: "127.0.0.1", port: second.port },
          ],
          viaProxy: true,
        }),
        (error: unknown) =>
          error instanceof ConnectionLostError &&
          error.requestWasSent === false &&
          (error.cause as NodeJS.ErrnoException).code === "ECONNREFUSED",
      );
      assert.equal(second.listProxiesCount(), 0);
      assert.equal(live.connectionCount(), 0);
    } finally {
      await Promise.all([first.close(), second.close(), live.close()]);
    }
  });

  it("rejects connect with a clear error when no proxies are registered", async () => {
    const discovery = await startMockDiscovery([]);
    try {
      await assert.rejects(
        NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }], viaProxy: true }),
        /no proxies registered/,
      );
    } finally {
      await discovery.close();
    }
  });

  it("rejects connect with a clear error when viaProxy is pointed at a cache node", async () => {
    const node = await startMockNode();
    try {
      await assert.rejects(
        NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }], viaProxy: true }),
        /not a discovery server/,
      );
    } finally {
      await node.close();
    }
  });

  it("reconnects by re-fetching Q and landing on the surviving proxy", async () => {
    const [proxyA, proxyB] = await Promise.all([startMockNode(), startMockNode()]);
    const byAddress = new Map([
      [proxyA.address, proxyA],
      [proxyB.address, proxyB],
    ]);
    const discovery = await startMockDiscovery([]);
    discovery.setProxies([
      { name: "proxy-a", address: proxyA.address },
      { name: "proxy-b", address: proxyB.address },
    ]);
    try {
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: discovery.port }],
        viaProxy: true,
      });
      try {
        await client.set("k", "v");

        const landedAddress = proxyAddressOf(client);
        const dead = byAddress.get(landedAddress)!;
        const survivorAddress = landedAddress === proxyA.address ? proxyB.address : proxyA.address;
        const survivor = byAddress.get(survivorAddress)!;

        // Fully closing the dead proxy's server (not just dropping its
        // connections) makes both the same-proxy redial and any stray
        // dial during the Q-refresh fail fast, instead of hanging on a
        // half-open TCP handshake.
        await dead.close();
        await waitFor(() => singleConnectionClosed(client), "the client to notice the dead proxy");

        assert.equal(await client.get("k"), null);
        assert.equal(proxyAddressOf(client), survivorAddress);
        assert.ok(survivor.connectionCount() > 0);
      } finally {
        await client.close();
      }
    } finally {
      await Promise.all([discovery.close(), proxyA.close().catch(() => {}), proxyB.close().catch(() => {})]);
    }
  });

  it("a failover leaves the proxy that just failed out of the candidates (issue #2203)", async () => {
    // Regression: refreshProxyTarget dialed the whole fresh roster in
    // random order, so it could redial the proxy that had just failed
    // (one extra dial when refused, a whole connect deadline when
    // black-holed). Math.random is pinned so the shuffle keeps roster
    // order, which puts the failed proxy first.
    const port = await revivablePort();
    const proxyA = await startMockNode({ port });
    const proxyB = await startMockNode();
    const discovery = await startMockDiscovery([]);
    discovery.setProxies([
      { name: "proxy-a", address: proxyA.address },
      { name: "proxy-b", address: proxyB.address },
    ]);
    const random = mock.method(Math, "random", () => 0.99);
    // proxy-a's address comes back as something that is not a proxy: it
    // answers the handshake with garbage, which fails a dial at once and
    // (unlike a bare reset) is not retried with the legacy handshake, so
    // each dial is exactly one connection here.
    let dials = 0;
    const held: Socket[] = [];
    const hole = createServer((socket) => {
      dials++;
      held.push(socket);
      socket.on("error", () => {});
      socket.end("HTTP/1.1 400 Bad Request\r\n\r\n");
    });
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }], viaProxy: true });
      try {
        assert.equal(proxyAddressOf(client), proxyA.address);
        await proxyA.close();
        await waitFor(() => singleConnectionClosed(client), "the client to notice the dead proxy");
        await new Promise<void>((resolve) => hole.listen(port, "127.0.0.1", () => resolve()));

        assert.equal(await client.get("k"), null);
        assert.equal(proxyAddressOf(client), proxyB.address);
        // Only the same-proxy redial, never a failover candidate.
        assert.equal(dials, 1);
      } finally {
        await client.close();
      }
    } finally {
      random.mock.restore();
      for (const socket of held) socket.destroy();
      await new Promise<void>((resolve) => hole.close(() => resolve()));
      await Promise.all([discovery.close(), proxyB.close()]);
    }
  });

  it("a failover still redials the failed proxy when the roster lists nothing else (issue #2203)", async () => {
    const port = await revivablePort();
    let proxyA = await startMockNode({ port });
    const discovery = await startMockDiscovery([]);
    discovery.setProxies([{ name: "proxy-a", address: proxyA.address }]);
    try {
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: discovery.port }],
        viaProxy: true,
        disableReconnectCooldown: true,
      });
      try {
        await proxyA.close();
        await waitFor(() => singleConnectionClosed(client), "the client to notice the dead proxy");
        // The same-proxy redial fails; the proxy is back by the time the
        // failover runs, so only the failover can reach it.
        await assert.rejects(client.get("k"));
        proxyA = await startMockNode({ port });
        await (client as any).refreshProxyTarget();
        assert.equal(singleConnectionClosed(client), false);
        assert.equal(proxyA.connectionCount(), 1);
      } finally {
        await client.close();
      }
    } finally {
      await Promise.all([discovery.close(), proxyA.close().catch(() => {})]);
    }
  });

  it("leaves no socket open after close() when concurrent requests fail over together (issue #2171)", async () => {
    // Regression: a second forced refresh queued behind the first dialed
    // the survivor again and replaced `target` without closing the
    // connection the first had installed, which then outlived close().
    for (let round = 0; round < 3; round++) {
      const [proxyA, proxyB] = await Promise.all([startMockNode(), startMockNode()]);
      const byAddress = new Map([
        [proxyA.address, proxyA],
        [proxyB.address, proxyB],
      ]);
      const discovery = await startMockDiscovery([]);
      discovery.setProxies([
        { name: "proxy-a", address: proxyA.address },
        { name: "proxy-b", address: proxyB.address },
      ]);
      try {
        const client = await NanocachedClient.connect({
          addresses: [{ host: "127.0.0.1", port: discovery.port }],
          viaProxy: true,
        });
        const landedAddress = proxyAddressOf(client);
        const survivor = byAddress.get(landedAddress === proxyA.address ? proxyB.address : proxyA.address)!;
        try {
          await byAddress.get(landedAddress)!.close();
          await Promise.allSettled(Array.from({ length: 50 }, (_, i) => client.get(`k${i}`)));
          // Let a follow-up forced refresh (200 ms interval) run.
          await delay(400);
          assert.equal(survivor.openConnectionCount(), 1);
        } finally {
          await client.close();
        }
        await waitFor(() => survivor.openConnectionCount() === 0, "every socket to the surviving proxy to close");
      } finally {
        await Promise.all([discovery.close(), proxyA.close().catch(() => {}), proxyB.close().catch(() => {})]);
      }
    }
  });

  const bulkOps: Array<{
    name: string;
    run: (client: NanocachedClient) => Promise<unknown>;
    expected: unknown;
    drop: (proxy: MockNode) => void;
    frames: (proxy: MockNode) => number;
  }> = [
    {
      name: "getMany",
      run: (client) => client.getMany(["k", "missing"]),
      expected: new Map([["k", "v"]]),
      drop: (proxy) => proxy.dropMultiGetOnce(),
      frames: (proxy) => proxy.multiGetCount(),
    },
    {
      name: "setMany",
      run: async (client) => {
        await client.setMany({ k: "new" });
        return client.get("k");
      },
      expected: "new",
      drop: (proxy) => proxy.dropMultiSetOnce(),
      frames: (proxy) => proxy.multiSetCount(),
    },
    {
      name: "touchMany",
      run: (client) => client.touchMany(["k", "missing"], 60),
      expected: new Map([
        ["k", true],
        ["missing", false],
      ]),
      drop: (proxy) => proxy.failMultiTouchAfter(0),
      frames: (proxy) => proxy.multiTouchFrames().length,
    },
    {
      name: "getManyAndTouch",
      run: (client) => client.getManyAndTouch(["k", "missing"], 60),
      expected: new Map([["k", "v"]]),
      drop: (proxy) => proxy.failMultiTouchAfter(0),
      frames: (proxy) => proxy.multiTouchFrames().length,
    },
    {
      name: "clear",
      run: async (client) => {
        await client.namespace("ns").clear();
        return client.namespace("ns").get("k");
      },
      expected: null,
      drop: (proxy) => proxy.failClearOnce(),
      frames: (proxy) => proxy.clearCount(),
    },
    {
      name: "clearAll",
      run: async (client) => {
        await client.clearAll();
        return client.get("k");
      },
      expected: null,
      drop: (proxy) => proxy.failClearOnce(),
      frames: (proxy) => proxy.clearCount(),
    },
  ];

  for (const { name, run } of bulkOps) {
    it(`${name} fails over to the surviving proxy once the pinned one is gone (issue #2170)`, async () => {
      // Regression: only the single-key operations' retry wrapper reached
      // refreshProxyTarget, so a client using only these kept redialing
      // the dead proxy and failing with ECONNREFUSED.
      const [proxyA, proxyB] = await Promise.all([startMockNode(), startMockNode()]);
      const byAddress = new Map([
        [proxyA.address, proxyA],
        [proxyB.address, proxyB],
      ]);
      const discovery = await startMockDiscovery([]);
      discovery.setProxies([
        { name: "proxy-a", address: proxyA.address },
        { name: "proxy-b", address: proxyB.address },
      ]);
      try {
        const client = await NanocachedClient.connect({
          addresses: [{ host: "127.0.0.1", port: discovery.port }],
          viaProxy: true,
        });
        try {
          const landedAddress = proxyAddressOf(client);
          const survivorAddress = landedAddress === proxyA.address ? proxyB.address : proxyA.address;
          await byAddress.get(landedAddress)!.close();
          await waitFor(() => singleConnectionClosed(client), "the client to notice the dead proxy");

          await run(client);
          assert.equal(proxyAddressOf(client), survivorAddress);
          assert.ok(byAddress.get(survivorAddress)!.connectionCount() > 0);
        } finally {
          await client.close();
        }
      } finally {
        await Promise.all([discovery.close(), proxyA.close().catch(() => {}), proxyB.close().catch(() => {})]);
      }
    });
  }

  async function withProxyClient(
    run: (client: NanocachedClient, proxy: MockNode) => Promise<void>,
    options: Parameters<typeof startMockNode>[0] = {},
  ): Promise<void> {
    const proxy = await startMockNode(options);
    const discovery = await startMockDiscovery([]);
    discovery.setProxies([{ name: "proxy-1", address: proxy.address }]);
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }], viaProxy: true });
      try {
        await run(client, proxy);
      } finally {
        await client.close();
      }
    } finally {
      await Promise.all([discovery.close(), proxy.close().catch(() => {})]);
    }
  }

  for (const { name, run, expected, drop, frames } of bulkOps) {
    it(`${name} is resent once when its connection is lost in flight (issue #2529)`, () =>
      withProxyClient(async (client, proxy) => {
        await client.set("k", "v");
        await client.namespace("ns").set("k", "v");
        drop(proxy);
        assert.deepEqual(await run(client), expected);
        assert.equal(frames(proxy), 2);
        assert.equal(proxy.connectionCount(), 2);
      }));

    it(`${name} is not resent to a single node (issue #2529)`, async () => {
      const node = await startMockNode();
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        drop(node);
        await assert.rejects(run(client), ConnectionLostError);
        assert.equal(frames(node), 1);
      } finally {
        await client.close();
        await node.close();
      }
    });

    it(`${name} is not resent after a request timeout (issue #2529)`, async () => {
      const timeoutMs = REQUEST_TIMEOUT_TUNING.timeoutMs;
      try {
        REQUEST_TIMEOUT_TUNING.timeoutMs = 200;
        await withProxyClient(async (client, proxy) => {
          proxy.goSilentAfterHandshake();
          await assert.rejects(run(client), /request timed out/);
          assert.equal(proxy.silentHeld(), 1);
          assert.equal(proxy.connectionCount(), 1);
        });
      } finally {
        REQUEST_TIMEOUT_TUNING.timeoutMs = timeoutMs;
      }
    });
  }

  it("a batch whose resend is lost too rejects without a third attempt (issue #2529)", () =>
    withProxyClient(async (client, proxy) => {
      proxy.dropMultiGetOnce();
      proxy.dropMultiGetOnce(1);
      await assert.rejects(client.getMany(["k"]), ConnectionLostError);
      assert.equal(proxy.multiGetCount(), 2);
    }));

  for (const { name, run } of bulkOps) {
    it(`${name} reports a frame the lost proxy may have applied as sent when the redial fails (issue #2529)`, () =>
      withProxyClient(async (client, proxy) => {
        proxy.goSilentAfterHandshake();
        const rejected = assert.rejects(
          run(client),
          (error: unknown) => error instanceof ConnectionLostError && error.requestWasSent,
        );
        await waitFor(() => proxy.silentHeld() === 1, "the frame to reach the proxy");
        await proxy.close();
        await rejected;
      }));
  }

  it("a touchMany lost by one proxy and refused by the next reports the refusal", () =>
    withProxyClient(async (client, proxy) => {
      const older = await startMockNode({ withoutMultiTouch: true });
      const discovery = await startMockDiscovery([]);
      discovery.setProxies([{ name: "proxy-2", address: older.address }]);
      try {
        (client as any).addresses = [{ host: "127.0.0.1", port: discovery.port }];
        proxy.goSilentAfterHandshake();
        const rejected = assert.rejects(client.touchMany(["k"], 30), ServerTooOldError);
        await waitFor(() => proxy.silentHeld() === 1, "the frame to reach the first proxy");
        await proxy.close();
        await rejected;
      } finally {
        await Promise.all([discovery.close(), older.close()]);
      }
    }));

  it("a split setMany cut off by close() still names the keys it stored (issue #2529)", () =>
    withProxyClient(async (client, proxy) => {
      const keys = Array.from({ length: 401 }, (_, i) => `k${i}`);
      proxy.delayMultiSets(100);
      const rejected = assert.rejects(client.setMany(Object.fromEntries(keys.map((key) => [key, "v"]))), (error: unknown) => {
        assert.ok(error instanceof PartialConnectionLostError);
        assert.deepEqual(error.partialValues, keys.slice(0, 400));
        return true;
      });
      await waitFor(() => proxy.multiSetCount() === 2, "the second frame to reach the proxy");
      await client.close();
      await rejected;
    }));

  it("only the lost sub-frame of a split batch is resent (issue #2529)", () =>
    withProxyClient(async (client, proxy) => {
      const values = Object.fromEntries(Array.from({ length: 401 }, (_, i) => [`k${i}`, `v${i}`]));
      proxy.dropMultiSetOnce(1);
      await client.setMany(values);
      assert.deepEqual(proxy.multiSetKeyCounts(), [400, 1, 1]);
      proxy.dropMultiGetOnce(1);
      assert.deepEqual(Object.fromEntries(await client.getMany(Object.keys(values))), values);
      assert.equal(proxy.multiGetCount(), 3);
      proxy.failMultiTouchAfter(1);
      await client.touchMany(Object.keys(values), 60);
      assert.deepEqual(
        proxy.multiTouchFrames().map(({ keys }) => keys.length),
        [400, 1, 1],
      );
    }));

  for (const op of ["touchMany", "getManyAndTouch"] as const) {
    it(`an expiring ${op} whose connection is lost in flight is not resent (issue #2529)`, () =>
      withProxyClient(async (client, proxy) => {
        await client.set("k", "v");
        proxy.failMultiTouchAfter(0);
        await assert.rejects(
          client[op](["k"], 0),
          (error: unknown) => error instanceof ConnectionLostError && error.requestWasSent,
        );
        assert.equal(proxy.multiTouchFrames().length, 1);
      }));

    it(`an expiring ${op} that never reached the proxy is resent (issue #2529)`, () =>
      withProxyClient(
        async (client, proxy) => {
          await client.set("k", "v");
          const refused = assert.rejects(client.get("k"));
          const touched = await client[op](["k"], 0);
          await refused;
          assert.deepEqual(touched, new Map<string, boolean | string>([["k", op === "touchMany" ? true : "v"]]));
          assert.equal(proxy.multiTouchFrames().length, 1);
          assert.equal(proxy.store.has("k"), false);
        },
        { rejectGets: true },
      ));
  }

  it("prunes the departed proxy's reconnect cooldown once refreshProxyTarget swaps to a new one (issue #296)", async () => {
    // Regression: refreshProxyTarget used to swap `target.address` to the
    // new proxy without ever deleting the old address's entry from
    // reconnectCooldowns (only cluster-mode refreshNodeList pruned it) —
    // in a long-lived viaProxy client behind a churning proxy fleet, that
    // leaked one dead entry per departed proxy forever.
    const [proxyA, proxyB] = await Promise.all([startMockNode(), startMockNode()]);
    const byAddress = new Map([
      [proxyA.address, proxyA],
      [proxyB.address, proxyB],
    ]);
    const discovery = await startMockDiscovery([]);
    discovery.setProxies([
      { name: "proxy-a", address: proxyA.address },
      { name: "proxy-b", address: proxyB.address },
    ]);
    try {
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: discovery.port }],
        viaProxy: true,
      });
      try {
        await client.set("k", "v");

        const landedAddress = proxyAddressOf(client);
        const dead = byAddress.get(landedAddress)!;
        const survivorAddress = landedAddress === proxyA.address ? proxyB.address : proxyA.address;

        await dead.close();
        await waitFor(() => singleConnectionClosed(client), "the client to notice the dead proxy");

        // This get() forces the dead-proxy redial (arming its cooldown),
        // then the refresh-and-retry swaps to the survivor.
        assert.equal(await client.get("k"), null);
        assert.equal(proxyAddressOf(client), survivorAddress);

        const cooldowns: Map<string, unknown> = (client as any).reconnectCooldowns;
        assert.ok(!cooldowns.has(landedAddress), "cooldown for the departed proxy was not pruned");
      } finally {
        await client.close();
      }
    } finally {
      await Promise.all([discovery.close(), proxyA.close().catch(() => {}), proxyB.close().catch(() => {})]);
    }
  });

  it("rejects readHedgeAfterMs — a proxy connection has no replicas to hedge to (issue #488)", async () => {
    const proxy = await startMockNode();
    const discovery = await startMockDiscovery([]);
    discovery.setProxies([{ name: "proxy-1", address: proxy.address }]);
    try {
      await assert.rejects(
        () =>
          NanocachedClient.connect({
            addresses: [{ host: "127.0.0.1", port: discovery.port }],
            viaProxy: true,
            readHedgeAfterMs: 10,
          }),
        (error: Error) => error instanceof RangeError && error.message.includes("readHedgeAfterMs has no effect with viaProxy"),
      );
      // Nothing was dialed: the rejection is a configuration check, ahead of any socket.
      assert.equal(proxy.getCount(), 0);
    } finally {
      await Promise.all([discovery.close(), proxy.close()]);
    }
  });

  it("getMany reads a repeated key once", async () => {
    // A repeated key is read once and the result keyed once: sending
    // every copy would cost one `m` frame per 400 copies and retain one
    // reply per frame — hundreds of MB for 60 KB of request.
    const node = await startMockNode();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: node.port }] });
      try {
        await client.setMany({ a: "1", b: "2" });
        const values = await client.getMany(["a", "a", "b", "a", "b"]);
        assert.deepEqual(
          [...values.entries()],
          [
            ["a", "1"],
            ["b", "2"],
          ],
        );
        assert.equal(node.multiGetCount(), 1);

        const copies = await client.getMany(Array(20_000).fill("a"));
        assert.deepEqual([...copies.entries()], [["a", "1"]]);
        assert.equal(node.multiGetCount(), 2);
        const frames = node.multiGetFrameBytes();
        assert.ok(frames[frames.length - 1] < 64, `the frame for 20,000 copies of one key is ${frames[frames.length - 1]} bytes`);
      } finally {
        await client.close();
      }
    } finally {
      await node.close();
    }
  });

  it("getMany/setMany ride the single proxy connection, no owner grouping (issues #128/#150/#151)", async () => {
    const proxy = await startMockNode();
    const discovery = await startMockDiscovery([]);
    discovery.setProxies([{ name: "proxy-1", address: proxy.address }]);
    try {
      const client = await NanocachedClient.connect({
        addresses: [{ host: "127.0.0.1", port: discovery.port }],
        viaProxy: true,
      });
      try {
        await client.setMany({ a: "1", b: "2" });
        assert.equal(proxy.multiSetCount(), 1);

        const values = await client.getMany(["a", "b", "missing"]);
        assert.equal(values.get("a"), "1");
        assert.equal(values.get("b"), "2");
        assert.equal(values.has("missing"), false);
        assert.equal(proxy.multiGetCount(), 1);
      } finally {
        await client.close();
      }
    } finally {
      await Promise.all([discovery.close(), proxy.close()]);
    }
  });

  for (const op of ["touch", "getAndTouch"] as const) {
    it(`an expiring ${op} whose redial to the old proxy times out fails over to the next proxy (issue #1942)`, async () => {
      const port = await revivablePort();
      const proxyA = await startMockNode({ port });
      const proxyB = await startMockNode();
      const discovery = await startMockDiscovery([]);
      discovery.setProxies([{ name: "proxy-a", address: proxyA.address }]);
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }], viaProxy: true });
      // proxy-a's address comes back accepting TCP but never answering the handshake.
      const held: Socket[] = [];
      const hole = createServer((socket) => {
        held.push(socket);
        socket.on("error", () => {});
      });
      try {
        await proxyA.close();
        const target = (client as any).target;
        for (let i = 0; i < 200 && !target.connection.isClosed(); i++) await new Promise((resolve) => setTimeout(resolve, 10));
        await new Promise<void>((resolve) => hole.listen(port, "127.0.0.1", () => resolve()));
        const seeder = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: proxyB.port }] });
        await seeder.set("k", "5");
        await seeder.close();
        discovery.setProxies([{ name: "proxy-b", address: proxyB.address }]);
        if (op === "touch") assert.equal(await client.touch("k", 0), true);
        else assert.equal(await client.getAndTouch("k", 0), "5");
        assert.equal(proxyB.touches().length, 1);
        assert.equal(await client.get("k"), null);
      } finally {
        await client.close();
        for (const socket of held) socket.destroy();
        await new Promise<void>((resolve) => hole.close(() => resolve()));
        await Promise.all([discovery.close(), proxyB.close()]);
      }
    });
  }
});

describe("NanocachedClient refreshNodeList dials new nodes concurrently (issue #226)", () => {
  // refreshNodeList must dial every newly listed node concurrently, the
  // way connect()'s own bootstrap dial already does (issue #67) — not one
  // at a time in a for...of loop, which would stall every waiting
  // get/set/delete (maybeRefreshNodeList shares this one in-flight
  // promise) for up to N x the per-node dial time during a scale-out or a
  // mass rejoin after a partition heals.

  it("dials several slow-to-accept new nodes concurrently, not one at a time", async () => {
    const bootNode = await startMockNode();
    const discovery = await startMockDiscovery([{ name: "boot", address: bootNode.address }]);
    const authDelayMs = 200;
    const newNodeCount = 4;
    const newNodes = await Promise.all(Array.from({ length: newNodeCount }, () => startMockNode({ authDelayMs })));
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }] });
      try {
        discovery.setNodes([
          { name: "boot", address: bootNode.address },
          ...newNodes.map((node, i) => ({ name: `new-${i}`, address: node.address })),
        ]);

        const start = Date.now();
        // Forces a fresh refresh against the now-larger discovery response
        // (same direct-call pattern the other refreshNodeList tests use).
        await (client as any).refreshNodeList();
        const elapsed = Date.now() - start;

        // Sequential dialing would take at least newNodeCount * authDelayMs
        // (800ms here); concurrent dialing takes about one dial's worth
        // regardless of how many new nodes joined at once.
        assert.ok(
          elapsed < authDelayMs * 2,
          `refresh took ${elapsed}ms — expected close to one dial (${authDelayMs}ms), not ${newNodeCount} serial dials`,
        );

        const members = (client as any).target.members as Map<string, { connection: unknown }>;
        assert.equal(members.size, newNodeCount + 1);
        for (let i = 0; i < newNodeCount; i++) {
          assert.ok(members.get(`new-${i}`)?.connection !== null, `new-${i} was not installed with a live connection`);
        }
      } finally {
        await client.close();
      }
    } finally {
      await Promise.all([discovery.close(), bootNode.close(), ...newNodes.map((node) => node.close())]);
    }
  });

  it("one failing dial does not prevent the other new nodes from being installed", async () => {
    const bootNode = await startMockNode();
    const discovery = await startMockDiscovery([{ name: "boot", address: bootNode.address }]);
    const [nodeA, nodeB] = await Promise.all([startMockNode(), startMockNode()]);
    const deadPort = unreachablePort();
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }] });
      try {
        assert.equal(client.stats().refreshFailures, 0);
        discovery.setNodes([
          { name: "boot", address: bootNode.address },
          { name: "node-a", address: nodeA.address },
          { name: "dead", address: `127.0.0.1:${deadPort}` },
          { name: "node-b", address: nodeB.address },
        ]);

        await (client as any).refreshNodeList();

        // The two reachable new nodes dialed alongside the dead one are
        // installed. Regression (pass-7 audit): the unreachable new node is
        // ALSO installed, with a null connection, so it stays in the ring —
        // matching connect()'s tolerant bootstrap (issue #67) and the
        // Go/Rust/.NET SDKs. Dropping it would make this client's HashRing
        // rank keys near it differently from every peer that reached it
        // until the next refresh; kept, its keys fail over per request and
        // its cooldown is armed. The refresh did produce a node list, so a
        // failed dial of one new node is not a refresh failure.
        assert.equal(client.stats().refreshFailures, 0);
        const members = (client as any).target.members as Map<string, { connection: unknown; address: string }>;
        assert.ok(members.get("node-a")?.connection !== null, "node-a was not installed");
        assert.ok(members.get("node-b")?.connection !== null, "node-b was not installed");
        assert.ok(members.has("dead"), "the unreachable node must stay in the ring");
        assert.equal(members.get("dead")?.connection, null, "with no connection");
        const cooldowns = (client as any).reconnectCooldowns as Map<string, unknown>;
        assert.ok(cooldowns.has(`127.0.0.1:${deadPort}`), "its reconnect cooldown must be armed");
      } finally {
        await client.close();
      }
    } finally {
      await Promise.all([discovery.close(), bootNode.close(), nodeA.close(), nodeB.close()]);
    }
  });
});

describe("a Connection built over a socket that already closed (issue #574)", () => {
  // The window the peer-RST tests above exercise: a round builds its
  // Connections only once the slowest dial is done, so a socket reset in
  // between has emitted "close" before the Connection listens for it.
  async function closedSocket(): Promise<{ socket: Socket; close: () => Promise<void> }> {
    const server: Server = createServer((peer) => {
      peer.on("error", () => {});
      peer.resetAndDestroy();
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const address = server.address();
    if (address === null || typeof address === "string") throw new Error("bad address");
    const socket = new Socket();
    socket.on("error", () => {});
    await new Promise<void>((resolve) => {
      socket.once("close", () => resolve());
      socket.connect(address.port, "127.0.0.1");
    });
    assert.equal(socket.closed, true);
    return { socket, close: () => new Promise<void>((resolve) => server.close(() => resolve())) };
  }

  it("is closed at once and whenClosed() resolves instead of waiting for a close that never comes", async () => {
    const { socket, close } = await closedSocket();
    try {
      const connection = new Connection(socket);
      assert.equal(connection.isClosed(), true);
      await Promise.race([
        connection.whenClosed(),
        delay(5000).then(() => {
          throw new Error("whenClosed() did not resolve");
        }),
      ]);
      await assert.rejects(connection.get("k"));
    } finally {
      await close();
    }
  });

  it("close() returns when a member was reset between identify and the end of the dial round", async () => {
    // Same shape as the peer-RST tests below, awaited: this used to hang.
    const resetting = createServer((peer) => {
      peer.on("error", () => {});
      peer.once("data", () => {
        peer.write("OnT\n");
        setTimeout(() => peer.resetAndDestroy(), 30);
      });
    });
    await new Promise<void>((resolve) => resetting.listen(0, "127.0.0.1", resolve));
    const resettingAddress = resetting.address();
    if (resettingAddress === null || typeof resettingAddress === "string") throw new Error("bad address");
    const slow = await startMockNode({ authDelayMs: 400 });
    const discovery = await startMockDiscovery([
      { name: "a-resetting", address: `127.0.0.1:${resettingAddress.port}` },
      { name: "b-slow", address: slow.address },
    ]);
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }] });
      await Promise.race([
        client.close(),
        delay(5000).then(() => {
          throw new Error("close() did not resolve");
        }),
      ]);
    } finally {
      await Promise.all([discovery.close(), new Promise<void>((resolve) => resetting.close(() => resolve())), slow.close()]);
    }
  });
});

describe("identified sockets waiting on sibling dials survive a peer RST (orphaned error listener)", () => {
  // A socket that finished connectAndIdentify sat with no `error`
  // listener until `new Connection(...)` attached one, which a bootstrap
  // or refresh round only does after its *slowest* dial finishes (up to
  // the 5 s dial deadline). A peer RST in that window was an uncaught
  // ECONNRESET and killed the process.

  /** A "node" that completes the identify handshake, then RSTs the
   * connection shortly after — while the other dial in the round is still
   * pending. */
  async function startResettingNode(): Promise<{ address: string; close: () => Promise<void> }> {
    const server: Server = createServer((socket) => {
      socket.on("error", () => {});
      socket.once("data", () => {
        socket.write("OnT\n");
        setTimeout(() => socket.resetAndDestroy(), 30);
      });
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const address = server.address();
    if (address === null || typeof address === "string") throw new Error("bad address");
    return {
      address: `127.0.0.1:${address.port}`,
      close: () => new Promise<void>((resolve) => server.close(() => resolve())),
    };
  }

  /** Collects uncaught exceptions for the duration of `body`, so a
   * regression is an assertion failure here rather than a crashed runner. */
  async function collectingUncaught(body: () => Promise<void>): Promise<Error[]> {
    const uncaught: Error[] = [];
    const listener = (error: Error) => uncaught.push(error);
    process.on("uncaughtException", listener);
    try {
      await body();
      await delay(100);
    } finally {
      process.off("uncaughtException", listener);
    }
    return uncaught;
  }

  it("connect(): a node that resets while a slower sibling is still dialing does not crash the process", async () => {
    const resetting = await startResettingNode();
    const slow = await startMockNode({ authDelayMs: 400 });
    const discovery = await startMockDiscovery([
      { name: "a-resetting", address: resetting.address },
      { name: "b-slow", address: slow.address },
    ]);
    try {
      const uncaught = await collectingUncaught(async () => {
        const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }] });
        await client.close();
      });
      assert.deepEqual(
        uncaught.map((error) => error.message),
        [],
      );
    } finally {
      await Promise.all([discovery.close(), resetting.close(), slow.close()]);
    }
  });

  it("refreshNodeList(): a new node that resets while a slower sibling is still dialing does not crash the process", async () => {
    const bootNode = await startMockNode();
    const resetting = await startResettingNode();
    const slow = await startMockNode({ authDelayMs: 400 });
    const discovery = await startMockDiscovery([{ name: "boot", address: bootNode.address }]);
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }] });
      try {
        discovery.setNodes([
          { name: "boot", address: bootNode.address },
          { name: "a-resetting", address: resetting.address },
          { name: "b-slow", address: slow.address },
        ]);
        const uncaught = await collectingUncaught(async () => {
          await (client as any).refreshNodeList();
        });
        assert.deepEqual(
          uncaught.map((error) => error.message),
          [],
        );
      } finally {
        await client.close();
      }
    } finally {
      await Promise.all([discovery.close(), bootNode.close(), resetting.close(), slow.close()]);
    }
  });
});

describe("a malformed roster address is one unreachable node, not a failed round", () => {
  for (const bad of ["no-port-here", "127.0.0.1:99999"]) {
    it(`connect(): "${bad}" is installed as an unreachable member and siblings stay connected`, async () => {
      const good = await startMockNode();
      const discovery = await startMockDiscovery([
        { name: "a-good", address: good.address },
        { name: "b-bad", address: bad },
      ]);
      try {
        const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }] });
        try {
          const members = (client as any).target.members as Map<string, { connection: unknown }>;
          assert.notEqual(members.get("a-good")?.connection, null);
          assert.equal(members.get("b-bad")?.connection, null);
        } finally {
          await client.close();
        }
      } finally {
        await Promise.all([discovery.close(), good.close()]);
      }
    });

    it(`refreshNodeList(): "${bad}" after a good new node does not abort the round or orphan its dial`, async () => {
      const bootNode = await startMockNode();
      const good = await startMockNode();
      const discovery = await startMockDiscovery([{ name: "boot", address: bootNode.address }]);
      try {
        const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }] });
        try {
          discovery.setNodes([
            { name: "boot", address: bootNode.address },
            { name: "a-good", address: good.address },
            { name: "b-bad", address: bad },
          ]);
          await (client as any).refreshNodeList();

          const members = (client as any).target.members as Map<string, { connection: unknown }>;
          assert.notEqual(members.get("a-good")?.connection, null);
          assert.equal(members.get("b-bad")?.connection, null);
          assert.equal(client.stats().refreshFailures, 0);
        } finally {
          await client.close();
        }
      } finally {
        await Promise.all([discovery.close(), bootNode.close(), good.close()]);
      }
    });
  }
});

describe("a big roster is dialed with bounded concurrency", () => {
  // A discovery server may list up to 65536 nodes; dialing them all at
  // once opened that many sockets in one tick. Every roster entry below
  // points at the same slow-to-handshake server, which records how many
  // identify handshakes it has in flight at once.
  async function startCountingNode(): Promise<{
    address: string;
    maxInFlight: () => number;
    accepted: () => number;
    close: () => Promise<void>;
  }> {
    let inFlight = 0;
    let max = 0;
    let accepted = 0;
    const sockets = new Set<import("node:net").Socket>();
    const server: Server = createServer((socket) => {
      sockets.add(socket);
      socket.on("close", () => sockets.delete(socket));
      socket.on("error", () => {});
      accepted++;
      inFlight++;
      max = Math.max(max, inFlight);
      socket.once("data", () => {
        setTimeout(() => {
          inFlight--;
          socket.write("OnT\n");
        }, 25);
      });
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const address = server.address();
    if (address === null || typeof address === "string") throw new Error("bad address");
    return {
      address: `127.0.0.1:${address.port}`,
      maxInFlight: () => max,
      accepted: () => accepted,
      close: () =>
        new Promise<void>((resolve) => {
          for (const socket of sockets) socket.destroy();
          server.close(() => resolve());
        }),
    };
  }

  const rosterOf = (count: number, address: string) =>
    Array.from({ length: count }, (_, i) => ({ name: `node-${String(i).padStart(4, "0")}`, address }));

  it("connect(): dials a 300-node roster at most 64 at a time, and still installs every node", async () => {
    const counting = await startCountingNode();
    const discovery = await startMockDiscovery(rosterOf(300, counting.address));
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }] });
      try {
        const members = (client as any).target.members as Map<string, { connection: unknown }>;
        assert.equal(members.size, 300);
        for (const [name, member] of members) assert.notEqual(member.connection, null, `${name} has no connection`);
        assert.equal(counting.accepted(), 300);
        assert.ok(counting.maxInFlight() <= 64, `${counting.maxInFlight()} dials were in flight at once`);
        assert.ok(counting.maxInFlight() > 1, "the bound must still leave the dials concurrent");
      } finally {
        await client.close();
      }
    } finally {
      await Promise.all([discovery.close(), counting.close()]);
    }
  });

  it("refreshNodeList(): the same bound applies to a round of newly listed nodes", async () => {
    const bootNode = await startMockNode();
    const counting = await startCountingNode();
    const discovery = await startMockDiscovery([{ name: "boot", address: bootNode.address }]);
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }] });
      try {
        discovery.setNodes([{ name: "boot", address: bootNode.address }, ...rosterOf(300, counting.address)]);
        await (client as any).refreshNodeList();

        const members = (client as any).target.members as Map<string, { connection: unknown }>;
        assert.equal(members.size, 301);
        for (const [name, member] of members) assert.notEqual(member.connection, null, `${name} has no connection`);
        assert.equal(counting.accepted(), 300);
        assert.ok(counting.maxInFlight() <= 64, `${counting.maxInFlight()} dials were in flight at once`);
        assert.ok(counting.maxInFlight() > 1, "the bound must still leave the dials concurrent");
      } finally {
        await client.close();
      }
    } finally {
      await Promise.all([discovery.close(), bootNode.close(), counting.close()]);
    }
  });
});

describe("reconnect cooldown option", () => {
  async function rejects(options: Record<string, unknown>, pattern: RegExp) {
    await assert.rejects(
      // The address is never dialed: option validation runs first.
      NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: 1 }], ...options }),
      pattern,
    );
  }

  it("rejects a negative or non-finite reconnectCooldownMs", async () => {
    await rejects({ reconnectCooldownMs: -1 }, /reconnectCooldownMs must be a non-negative number/);
    await rejects({ reconnectCooldownMs: Number.NaN }, /reconnectCooldownMs must be a non-negative number/);
    await rejects({ reconnectCooldownMs: Infinity }, /reconnectCooldownMs must be a non-negative number/);
  });

  it("reads 0 and omitting as the default, and switches it off only with disableReconnectCooldown", () => {
    const base = { addresses: [{ host: "127.0.0.1", port: 1 }] };
    assert.equal(resolveReconnectCooldownMs(base), 1000);
    assert.equal(resolveReconnectCooldownMs({ ...base, reconnectCooldownMs: 0 }), 1000);
    assert.equal(resolveReconnectCooldownMs({ ...base, reconnectCooldownMs: 50 }), 50);
    assert.equal(resolveReconnectCooldownMs({ ...base, disableReconnectCooldown: true }), 0);
    assert.equal(resolveReconnectCooldownMs({ ...base, disableReconnectCooldown: true, reconnectCooldownMs: 0 }), 0);
  });

  it("rejects a readHedgeAfterMs above 365 days", async () => {
    const yearMs = 365 * 24 * 60 * 60 * 1000;
    await rejects(
      { readHedgeAfterMs: yearMs + 1 },
      /readHedgeAfterMs must be a positive number of milliseconds, at most 31536000000/,
    );
    await rejects({ readHedgeAfterMs: Infinity }, /readHedgeAfterMs must be a positive/);
  });

  it("accepts a readHedgeAfterMs of up to 365 days, and a value past setTimeout's range does not hedge at once", async () => {
    const names = ["5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6", "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47"];
    const [nodeA, nodeB] = await Promise.all([startMockNode(), startMockNode()]);
    const discovery = await startMockDiscovery(
      [
        { name: names[0], address: nodeA.address },
        { name: names[1], address: nodeB.address },
      ],
      { replication: 2 },
    );
    try {
      // 2 days and 365 days are both past 2^31-1 ms, where an unclamped
      // setTimeout fires after about a millisecond.
      for (const readHedgeAfterMs of [2 * 24 * 60 * 60 * 1000, 365 * 24 * 60 * 60 * 1000]) {
        const client = await NanocachedClient.connect({
          addresses: [{ host: "127.0.0.1", port: discovery.port }],
          readHedgeAfterMs,
        });
        try {
          await client.set("k", "v");
          const [primaryName] = new HashRing(names).owners(Buffer.from("k"), 2);
          const [primary, replica] = primaryName === names[0] ? [nodeA, nodeB] : [nodeB, nodeA];
          const replicaGetsBefore = replica.getCount();
          primary.delayGets(100);
          assert.equal(await client.get("k"), "v");
          assert.equal(replica.getCount(), replicaGetsBefore, "the read hedged to the replica at once");
        } finally {
          await client.close();
        }
      }
    } finally {
      await Promise.all([discovery.close(), nodeA.close(), nodeB.close()]);
    }
  });

  it("throws a RangeError, not a NanocachedError, for caller mistakes in the options", async () => {
    await assert.rejects(NanocachedClient.connect({ addresses: [] }), RangeError);
    await assert.rejects(
      NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: 1 }], reconnectCooldownMs: -1 }),
      (error: Error) => error instanceof RangeError && !(error instanceof NanocachedError),
    );
  });

  it("rejects disableReconnectCooldown combined with a non-zero reconnectCooldownMs", async () => {
    await rejects({ disableReconnectCooldown: true, reconnectCooldownMs: 50 }, /contradicts a non-zero reconnectCooldownMs/);
  });
});

describe("a listed address that answers as a discovery server instead of a node", () => {
  // The address is real and listening, but it identifies as a discovery
  // (what an address reused by another server kind looks like). Nothing is
  // written to it, so every operation that meets it is safe to refresh and
  // reroute, even a non-idempotent one.
  const goodName = "5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6";
  const otherName = "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47";

  function keyOwnedBy(name: string, names: string[]): string {
    for (let i = 0; ; i++) {
      const key = `non-node-${i}`;
      if (new HashRing(names).owners(Buffer.from(key), 1)[0] === name) return key;
    }
  }

  const operations: Array<[string, (client: NanocachedClient, key: string) => Promise<unknown>]> = [
    ["set", (client, key) => client.set(key, "v")],
    ["incr", (client, key) => client.incr(key)],
  ];

  for (const [label, operation] of operations) {
    it(`${label} refreshes and reroutes when a freshly listed node answers as a non-node`, async () => {
      const good = await startMockNode();
      // Its address answers as a discovery server: a non-node.
      const impostor = await startMockDiscovery([]);
      const discovery = await startMockDiscovery([{ name: goodName, address: good.address }]);
      try {
        const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }] });
        try {
          // The refresh lists the impostor as a node: its dial identifies as a
          // non-node and the cooldown caches that error.
          discovery.setNodes([
            { name: goodName, address: good.address },
            { name: otherName, address: impostor.address },
          ]);
          // (refreshNodeList itself, not maybeRefreshNodeList: a forced refresh
          // right before the operation's own would be spaced out or shared.)
          await (client as any).refreshNodeList();
          assert.equal((client as any).target.members.get(otherName).connection, null);
          // Discovery has since dropped it; the client's ring has not yet.
          discovery.setNodes([{ name: goodName, address: good.address }]);

          const key = keyOwnedBy(otherName, [goodName, otherName]);
          const listsBefore = discovery.listCount();
          await operation(client, key);
          assert.ok(discovery.listCount() > listsBefore, "the failure must trigger a node-list refresh");
          assert.ok(good.store.has(key) || good.incrCount() === 1, "the write must have been rerouted to the remaining node");
        } finally {
          await client.close();
        }
      } finally {
        await Promise.all([good.close(), impostor.close(), discovery.close()]);
      }
    });

    it(`${label} refreshes and reroutes when a redialed address no longer identifies as a node`, async () => {
      const [nodeA, nodeB] = await Promise.all([startMockNode(), startMockNode()]);
      const impostor = await startMockDiscovery([]);
      const discovery = await startMockDiscovery([
        { name: goodName, address: nodeA.address },
        { name: otherName, address: nodeB.address },
      ]);
      try {
        const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }] });
        try {
          const member = (client as any).target.members.get(otherName);
          const dead = member.connection as Connection;
          nodeB.dropConnections();
          await waitFor(() => dead.isClosed(), "the connection to be dropped");
          // The member's last-known address now answers as a discovery server;
          // discovery still lists the node at its real address.
          member.address = impostor.address;

          const key = keyOwnedBy(otherName, [goodName, otherName]);
          const listsBefore = discovery.listCount();
          await operation(client, key);
          assert.ok(discovery.listCount() > listsBefore, "the failure must trigger a node-list refresh");
          assert.ok(nodeB.store.has(key) || nodeB.incrCount() === 1, "the write must have reached the node after the refresh");
        } finally {
          await client.close();
        }
      } finally {
        await Promise.all([nodeA.close(), nodeB.close(), impostor.close(), discovery.close()]);
      }
    });
  }
});

describe("a listed address that answers as a discovery server at the initial connect", () => {
  const goodName = "5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6";
  const otherName = "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47";

  function keyOwnedBy(name: string, names: string[]): string {
    for (let i = 0; ; i++) {
      const key = `bootstrap-${i}`;
      if (new HashRing(names).owners(Buffer.from(key), 1)[0] === name) return key;
    }
  }

  it("connects, installing it as a dead member whose keys report a lost connection", async () => {
    const good = await startMockNode();
    const impostor = await startMockDiscovery([]);
    const discovery = await startMockDiscovery([
      { name: goodName, address: good.address },
      { name: otherName, address: impostor.address },
    ]);
    try {
      const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }] });
      try {
        assert.equal((client as any).target.members.get(otherName).connection, null);
        const cooldown = (client as any).reconnectCooldowns.get(impostor.address);
        assert.ok(cooldown.error instanceof ConnectionLostError);
        assert.equal(cooldown.error.requestWasSent, false);

        const goodKey = keyOwnedBy(goodName, [goodName, otherName]);
        await client.set(goodKey, "v");
        assert.ok(good.store.has(goodKey));
        await assert.rejects(client.set(keyOwnedBy(otherName, [goodName, otherName]), "v"), ConnectionLostError);
      } finally {
        await client.close();
      }
    } finally {
      await Promise.all([good.close(), impostor.close(), discovery.close()]);
    }
  });

  it("still fails connect() when no listed address is a node", async () => {
    const impostor = await startMockDiscovery([]);
    const discovery = await startMockDiscovery([{ name: otherName, address: impostor.address }]);
    try {
      await assert.rejects(
        NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }] }),
        /non-node address/,
      );
    } finally {
      await Promise.all([impostor.close(), discovery.close()]);
    }
  });
});

describe("a listed address that does not complete the A handshake", () => {
  // The address is real and listening, but it is some other protocol's
  // server (an HTTP server answering `400 Bad Request`), or a listener with
  // no backend behind it (a load balancer, a port forward, a TLS-only
  // service dropping a plaintext client) that accepts the connection and
  // closes it. The failure is raised during the `A` handshake, before any
  // frame of the operation exists, so every operation that meets it is safe
  // to refresh and reroute, even a non-idempotent one.
  const goodName = "5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6";
  const otherName = "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47";
  const replacementName = "c3b0a6d4-92e1-4f7a-8d55-1e0b7f6a9c28";

  type ListenerMode = "garbage" | "closeAtOnce" | "closeAfterA";

  async function startBrokenHandshakeListener(
    mode: ListenerMode,
  ): Promise<{ address: string; connections(): number; close(): Promise<void> }> {
    const sockets = new Set<Socket>();
    let connections = 0;
    const server = createServer((socket) => {
      connections++;
      sockets.add(socket);
      socket.on("error", () => {});
      socket.on("close", () => sockets.delete(socket));
      if (mode === "closeAtOnce") socket.end();
      else if (mode === "closeAfterA") socket.once("data", () => socket.end());
      else socket.once("data", () => socket.end("HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n"));
    });
    await new Promise<void>((resolve, reject) => {
      server.once("error", reject);
      server.listen(0, "127.0.0.1", () => resolve());
    });
    const port = (server.address() as { port: number }).port;
    return {
      address: `127.0.0.1:${port}`,
      connections: () => connections,
      close: async () => {
        for (const socket of sockets) socket.destroy();
        await new Promise<void>((resolve) => server.close(() => resolve()));
      },
    };
  }

  function keyOwnedBy(name: string, names: string[]): string {
    for (let i = 0; ; i++) {
      const key = `garbage-${i}`;
      if (new HashRing(names).owners(Buffer.from(key), 1)[0] === name) return key;
    }
  }

  type Operation = [
    string,
    (client: NanocachedClient, key: string) => Promise<unknown>,
    (node: MockNode, key: string) => boolean,
  ];
  const writes: Operation[] = [
    ["set", (client, key) => client.set(key, "v"), (node, key) => node.store.has(key)],
    ["incr", (client, key) => client.incr(key), (node) => node.incrCount() === 1],
    ["delete", (client, key) => client.delete(key), (node) => node.deleteCount() > 0],
  ];
  // A ttl-0 batch touch sends to the primaries only, and must treat the
  // chunk whose dial failed as never sent: it reroutes instead of failing.
  const touches: Operation[] = [
    [
      "touchMany(ttl 0)",
      (client, key) => client.touchMany([key], 0),
      (node, key) => node.multiTouchFrames().some((frame) => frame.keys.includes(key)),
    ],
    [
      "getManyAndTouch(ttl 0)",
      (client, key) => client.getManyAndTouch([key], 0),
      (node, key) => node.multiTouchFrames().some((frame) => frame.keys.includes(key)),
    ],
  ];

  const kinds: Array<{ mode: ListenerMode; what: string; message: RegExp; operations: Operation[] }> = [
    { mode: "garbage", what: "answers garbage to A", message: /unexpected response to A/, operations: [...writes, ...touches] },
    {
      mode: "closeAtOnce",
      what: "accepts the connection and closes it at once",
      message: /connection closed before the expected response arrived/,
      operations: writes,
    },
    {
      mode: "closeAfterA",
      what: "reads A and closes the connection",
      message: /connection closed before the expected response arrived/,
      operations: writes,
    },
  ];

  for (const { mode, what, message, operations } of kinds) {
    for (const [label, operation, reached] of operations) {
      it(`${label} refreshes and reroutes when a freshly listed node ${what}`, async () => {
        const good = await startMockNode();
        const broken = await startBrokenHandshakeListener(mode);
        const discovery = await startMockDiscovery([{ name: goodName, address: good.address }]);
        try {
          const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }] });
          try {
            // The refresh lists the broken address as a node: its dial fails
            // in the handshake and the cooldown caches that error.
            discovery.setNodes([
              { name: goodName, address: good.address },
              { name: otherName, address: broken.address },
            ]);
            await (client as any).refreshNodeList();
            assert.equal((client as any).target.members.get(otherName).connection, null);
            // Discovery has since dropped it; the client's ring has not yet.
            discovery.setNodes([{ name: goodName, address: good.address }]);

            const key = keyOwnedBy(otherName, [goodName, otherName]);
            const listsBefore = discovery.listCount();
            await operation(client, key);
            assert.ok(discovery.listCount() > listsBefore, "the failure must trigger a node-list refresh");
            assert.ok(reached(good, key), "the operation must have been rerouted to the remaining node");
          } finally {
            await client.close();
          }
        } finally {
          await Promise.all([good.close(), broken.close(), discovery.close()]);
        }
      });

      it(`${label} refreshes and reroutes when a redialed address ${what}`, async () => {
        const [nodeA, nodeB] = await Promise.all([startMockNode(), startMockNode()]);
        const broken = await startBrokenHandshakeListener(mode);
        const discovery = await startMockDiscovery([
          { name: goodName, address: nodeA.address },
          { name: otherName, address: nodeB.address },
        ]);
        try {
          const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }] });
          try {
            const member = (client as any).target.members.get(otherName);
            const dead = member.connection as Connection;
            nodeB.dropConnections();
            await waitFor(() => dead.isClosed(), "the connection to be dropped");
            // The member's last-known address now breaks the handshake;
            // discovery still lists the node at its real address.
            member.address = broken.address;

            const key = keyOwnedBy(otherName, [goodName, otherName]);
            const listsBefore = discovery.listCount();
            await operation(client, key);
            assert.equal(broken.connections() > 0, true, "the broken address was never dialed");
            assert.ok(discovery.listCount() > listsBefore, "the failure must trigger a node-list refresh");
            assert.ok(reached(nodeB, key), "the operation must have reached the node after the refresh");
          } finally {
            await client.close();
          }
        } finally {
          await Promise.all([nodeA.close(), nodeB.close(), broken.close(), discovery.close()]);
        }
      });
    }

    for (const [label, operation, reached] of operations) {
      it(`${label} refreshes and reroutes within the cooldown when an address listed at connect() ${what}`, async () => {
        const [good, replacement] = await Promise.all([startMockNode(), startMockNode()]);
        const broken = await startBrokenHandshakeListener(mode);
        const discovery = await startMockDiscovery([
          { name: goodName, address: good.address },
          { name: otherName, address: broken.address },
        ]);
        try {
          const client = await NanocachedClient.connect({
            addresses: [{ host: "127.0.0.1", port: discovery.port }],
            reconnectCooldownMs: 60_000,
          });
          try {
            assert.equal((client as any).target.members.get(otherName).connection, null);
            discovery.setNodes([
              { name: goodName, address: good.address },
              { name: replacementName, address: replacement.address },
            ]);

            const key = keyOwnedBy(otherName, [goodName, otherName]);
            const listsBefore = discovery.listCount();
            await operation(client, key);
            assert.ok(discovery.listCount() > listsBefore, "the failure must trigger a node-list refresh");
            assert.ok(reached(good, key) || reached(replacement, key), "the operation must have been rerouted");
          } finally {
            await client.close();
          }
        } finally {
          await Promise.all([good.close(), replacement.close(), broken.close(), discovery.close()]);
        }
      });
    }

    it(`connect() still rejects with the plain error when the only listed node ${what}`, async () => {
      const broken = await startBrokenHandshakeListener(mode);
      const discovery = await startMockDiscovery([{ name: otherName, address: broken.address }]);
      try {
        await assert.rejects(
          NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }] }),
          (error: unknown) =>
            error instanceof NanocachedError && !(error instanceof ConnectionLostError) && message.test(error.message),
        );
      } finally {
        await Promise.all([broken.close(), discovery.close()]);
      }
    });

    it(`the error a redial raises when the address ${what} is a never-sent ConnectionLostError`, async () => {
      const [nodeA, nodeB] = await Promise.all([startMockNode(), startMockNode()]);
      const broken = await startBrokenHandshakeListener(mode);
      const discovery = await startMockDiscovery([
        { name: goodName, address: nodeA.address },
        { name: otherName, address: nodeB.address },
      ]);
      try {
        const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }] });
        try {
          await assert.rejects(
            (client as any).openNodeConnection(broken.address),
            (error: unknown) =>
              error instanceof ConnectionLostError && error.requestWasSent === false && message.test(error.message),
          );
        } finally {
          await client.close();
        }
      } finally {
        await Promise.all([nodeA.close(), nodeB.close(), broken.close(), discovery.close()]);
      }
    });

    it(`the first connect() still rejects with the plain error when the address ${what}`, async () => {
      const broken = await startBrokenHandshakeListener(mode);
      try {
        const port = Number(broken.address.split(":")[1]);
        await assert.rejects(NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port }] }), (error: unknown) => {
          return error instanceof NanocachedError && !(error instanceof ConnectionLostError) && message.test(error.message);
        });
      } finally {
        await broken.close();
      }
    });
  }
});

describe("a request in flight when close() runs does not wait for a discovery dial (issue #1674)", () => {
  // In cluster mode the in-flight request is rejected as connection-lost
  // when close() destroys its connection, and the retry wrapper then asked
  // for a forced node-list refresh, which dialed discovery and waited out
  // the handshake deadline (5 s) before the request failed as closed. A
  // closed client has nothing to refresh: the request fails at once.
  const operations: Array<[string, (client: NanocachedClient, key: string) => Promise<unknown>]> = [
    ["get", (client, key) => client.get(key)],
    ["set", (client, key) => client.set(key, "v")],
    ["delete", (client, key) => client.delete(key)],
  ];

  for (const [label, run] of operations) {
    it(`${label} fails as closed promptly although discovery never completes its handshake`, async () => {
      const node = await startMockNode();
      const discovery = await startMockDiscovery([{ name: "n1", address: node.address }]);
      // Accepts TCP and never answers `A`.
      const sockets = new Set<Socket>();
      const silentDiscovery = createServer((socket) => {
        sockets.add(socket);
        socket.on("error", () => {});
        socket.on("close", () => sockets.delete(socket));
      });
      await new Promise<void>((resolve) => silentDiscovery.listen(0, "127.0.0.1", () => resolve()));
      try {
        const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }] });
        // The node handshakes and then stays silent: the request stays pending.
        node.goSilentAfterHandshake();
        const outcome = run(client, "k").then(
          () => ({ error: undefined as unknown, at: Date.now() }),
          (error: unknown) => ({ error, at: Date.now() }),
        );
        await delay(100);
        // From now on the only discovery address does not answer.
        (client as any).addresses = [{ host: "127.0.0.1", port: (silentDiscovery.address() as { port: number }).port }];

        const closedAt = Date.now();
        await client.close();
        const { error, at } = await outcome;
        assert.ok(error instanceof AlreadyClosedError, `expected AlreadyClosedError, got ${String(error)}`);
        assert.ok(at - closedAt < 1000, `the request failed ${at - closedAt} ms after close(), expected it at once`);
      } finally {
        for (const socket of sockets) socket.destroy();
        await Promise.all([
          node.close(),
          discovery.close(),
          new Promise<void>((resolve) => silentDiscovery.close(() => resolve())),
        ]);
      }
    });
  }
});

describe("a roster address with an IPv6 host", () => {
  // Discovery writes an IPv6 host in brackets (`[::1]:8356`); an older one
  // wrote it bare (`::1:8356`). Both must be dialable, so a client keeps
  // working while its discovery servers are upgraded.
  const name = "5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6";
  for (const form of ["bracketed", "bare"] as const) {
    it(`reaches a node listed with a ${form} IPv6 host`, async (t) => {
      let node: Awaited<ReturnType<typeof startMockNode>>;
      try {
        node = await startMockNode({ host: "::1" });
      } catch (error) {
        t.skip(`no IPv6 loopback: ${String(error)}`);
        return;
      }
      const address = form === "bracketed" ? `[::1]:${node.port}` : `::1:${node.port}`;
      const discovery = await startMockDiscovery([{ name, address }]);
      try {
        const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }] });
        try {
          await client.set("k", address);
          assert.equal(await client.get("k"), address);
        } finally {
          await client.close();
        }
      } finally {
        await Promise.all([node.close(), discovery.close()]);
      }
    });
  }
});

describe("a read whose connection is lost in flight is resent once to the same owner (issue #2186)", () => {
  const names = ["5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6", "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47"];

  async function withCluster(
    run: (client: NanocachedClient, primary: MockNode, replica: MockNode) => Promise<void>,
    clientOptions: { readHedgeAfterMs?: number; readRepair?: boolean } = {},
    nodeOptions: { rejectGets?: boolean } = {},
  ): Promise<void> {
    const [nodeA, nodeB] = await Promise.all([startMockNode(nodeOptions), startMockNode(nodeOptions)]);
    const discovery = await startMockDiscovery(
      [
        { name: names[0], address: nodeA.address },
        { name: names[1], address: nodeB.address },
      ],
      { replication: 2 },
    );
    const client = await NanocachedClient.connect({
      addresses: [{ host: "127.0.0.1", port: discovery.port }],
      ...clientOptions,
    });
    try {
      // Every test reads "k"; only its primary holds it, so a read that
      // moves on to the replica sees a miss.
      const [primaryName] = new HashRing(names).owners(Buffer.from("k"), 2);
      const [primary, replica] = primaryName === names[0] ? [nodeA, nodeB] : [nodeB, nodeA];
      await run(client, primary, replica);
    } finally {
      await client.close();
      await Promise.all([discovery.close(), nodeA.close(), nodeB.close()]);
    }
  }

  it("get: the primary's second connection serves the value", async () => {
    await withCluster(async (client, primary, replica) => {
      primary.store.set("k", Buffer.from("v"));
      const connectionsBefore = primary.connectionCount();
      primary.dropGetOnce();
      assert.equal(await client.get("k"), "v");
      assert.equal(primary.getCount(), 2);
      assert.equal(primary.connectionCount(), connectionsBefore + 1);
      assert.equal(replica.getCount(), 0, "the read moved on to the replica");
    });
  });

  it("get: a second loss on the same owner moves on to the next owner", async () => {
    await withCluster(async (client, primary, replica) => {
      primary.store.set("k", Buffer.from("v"));
      replica.store.set("k", Buffer.from("from-replica"));
      primary.dropGetOnce();
      primary.dropGetOnce(1);
      assert.equal(await client.get("k"), "from-replica");
      assert.equal(primary.getCount(), 2, "the primary got more than one resend");
      assert.equal(replica.getCount(), 1);
    });
  });

  it("get: a read that timed out is not resent to the same owner", async () => {
    const saved = REQUEST_TIMEOUT_TUNING.timeoutMs;
    REQUEST_TIMEOUT_TUNING.timeoutMs = 100;
    try {
      await withCluster(async (client, primary, replica) => {
        primary.store.set("k", Buffer.from("v"));
        replica.store.set("k", Buffer.from("from-replica"));
        primary.swallowGetOnce();
        assert.equal(await client.get("k"), "from-replica");
        assert.equal(primary.getCount(), 1, "the timed-out read was resent to the primary");
      });
    } finally {
      REQUEST_TIMEOUT_TUNING.timeoutMs = saved;
    }
  });

  it("get: a read the owners refuse with En is not resent to the same owner", async () => {
    // Issue #2184: an `En` is final, so the resend on a lost connection
    // must not redial and ask the same owner again.
    await withCluster(
      async (client, primary, replica) => {
        const primaryConnections = primary.connectionCount();
        const replicaConnections = replica.connectionCount();
        await assert.rejects(
          () => client.get("k"),
          (error: unknown) => {
            assert.ok(error instanceof ConnectionLostError);
            assert.match(error.message, /unexpected response from server: E/);
            return true;
          },
        );
        assert.equal(primary.getCount(), 1, "the refused read was resent to the primary");
        assert.equal(replica.getCount(), 1, "the refused read was resent to the replica");
        assert.equal(primary.connectionCount(), primaryConnections);
        assert.equal(replica.connectionCount(), replicaConnections);
      },
      {},
      { rejectGets: true },
    );
  });

  it("hedged get: the primary's leg is resent before the read hedges onward", async () => {
    await withCluster(
      async (client, primary, replica) => {
        primary.store.set("k", Buffer.from("v"));
        primary.dropGetOnce();
        assert.equal(await client.get("k"), "v");
        assert.equal(primary.getCount(), 2);
        assert.equal(replica.getCount(), 0, "the read hedged to the replica");
      },
      { readHedgeAfterMs: 5_000 },
    );
  });

  it("getMany: the owner's chunk is resent on its second connection", async () => {
    await withCluster(async (client, primary, replica) => {
      primary.store.set("k", Buffer.from("v"));
      primary.dropMultiGetOnce();
      assert.deepEqual(await client.getMany(["k"]), new Map([["k", "v"]]));
      assert.equal(primary.multiGetCount(), 2);
      assert.equal(replica.multiGetCount(), 0, "the chunk moved on to the replica");
    });
  });

  it("read repair: a probe of the replica is resent", async () => {
    await withCluster(
      async (client, primary, replica) => {
        replica.store.set("k", Buffer.from("from-replica"));
        replica.dropGetOnce();
        assert.equal(await client.get("k"), "from-replica");
        await waitFor(() => primary.store.has("k"), "the write-back");
        assert.equal(replica.getCount(), 3, "probe, its resend, and the recheck");
      },
      { readRepair: true },
    );
  });

  it("read repair: a recheck of the replica is resent and the write-back happens", async () => {
    await withCluster(
      async (client, primary, replica) => {
        replica.store.set("k", Buffer.from("from-replica"));
        // The replica's first G is the probe; the second is the recheck.
        replica.dropGetOnce(1);
        assert.equal(await client.get("k"), "from-replica");
        await waitFor(() => primary.store.has("k"), "the write-back");
        assert.equal(replica.getCount(), 3, "probe, recheck, and its resend");
      },
      { readRepair: true },
    );
  });

  it("read repair: a recheck of the primary is resent", async () => {
    await withCluster(
      async (client, primary, replica) => {
        replica.store.set("k", Buffer.from("from-replica"));
        // The primary's first G is the read that missed; the second is the recheck.
        primary.dropGetOnce(1);
        assert.equal(await client.get("k"), "from-replica");
        await waitFor(() => primary.store.has("k"), "the write-back");
        assert.equal(primary.getCount(), 3, "read, recheck, and its resend");
      },
      { readRepair: true },
    );
  });
});

describe("a stale node list is refreshed in the background (issue #2518)", () => {
  async function silentServer(port: number): Promise<{ accepted: () => number; close: () => Promise<void> }> {
    const sockets: Socket[] = [];
    const server = createServer((socket) => {
      sockets.push(socket);
      socket.on("error", () => {});
    });
    await new Promise<void>((resolve) => server.listen(port, "127.0.0.1", resolve));
    return {
      accepted: () => sockets.length,
      close: () => {
        for (const socket of sockets) socket.destroy();
        return new Promise<void>((resolve) => server.close(() => resolve()));
      },
    };
  }

  async function waitLonger(condition: () => boolean, what: string): Promise<void> {
    const deadline = performance.now() + 8_000;
    while (!condition()) {
      assert.ok(performance.now() < deadline, `timed out waiting for ${what}`);
      await delay(10);
    }
  }

  const makeStale = (client: NanocachedClient): void => {
    (client as any).lastNodeListFetch = Number.NEGATIVE_INFINITY;
  };

  it("a silent first discovery address does not stall operations", async () => {
    const node = await startMockNode();
    const roster = [{ name: "n1", address: node.address }];
    const first = await startMockDiscovery(roster);
    const second = await startMockDiscovery(roster);
    const client = await NanocachedClient.connect({
      addresses: [
        { host: "127.0.0.1", port: first.port },
        { host: "127.0.0.1", port: second.port },
      ],
    });
    await first.close();
    const silent = await silentServer(first.port);
    try {
      makeStale(client);
      const started = performance.now();
      await Promise.all(Array.from({ length: 50 }, () => client.get("k")));
      const elapsed = performance.now() - started;
      assert.ok(elapsed < 1_000, `50 concurrent gets took ${elapsed} ms`);

      await waitLonger(() => second.listCount() === 1, "the second address to be asked");
      await waitFor(() => (client as any).nodeListRefresh === null, "the refresh to end");
      assert.equal(silent.accepted(), 1);

      makeStale(client);
      await client.get("k");
      await waitFor(() => second.listCount() === 2, "a refresh from the address that last answered");
      assert.equal(silent.accepted(), 1, "the silent address was asked again");
    } finally {
      await client.close();
      await Promise.all([silent.close(), second.close(), node.close()]);
    }
  });

  it("a write reaches the owner that replaced a dead replica", async () => {
    const primary = await startMockNode();
    const replica = await startMockNode();
    const replacement = await startMockNode();
    const discovery = await startMockDiscovery(
      [
        { name: "n1", address: primary.address },
        { name: "n2", address: replica.address },
      ],
      { replication: 2 },
    );
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }] });
    try {
      const ring = new HashRing(["n1", "n2"]);
      const key = Array.from({ length: 100 }, (_, i) => `k${i}`).find((k) => ring.owners(Buffer.from(k), 1)[0] === "n1")!;
      await replica.close();
      discovery.setNodes([
        { name: "n1", address: primary.address },
        { name: "n3", address: replacement.address },
      ]);
      const fetch = (client as any).fetchNodeList.bind(client);
      (client as any).fetchNodeList = async () => {
        await delay(300);
        return fetch();
      };
      makeStale(client);

      await client.set(key, "v");

      assert.equal(replacement.store.get(key)?.toString(), "v");
    } finally {
      await client.close();
      await Promise.all([discovery.close(), primary.close(), replacement.close()]);
    }
  });

  it("close() ends a refresh waiting on a silent discovery and dials no further address", async () => {
    const node = await startMockNode();
    const roster = [{ name: "n1", address: node.address }];
    const first = await startMockDiscovery(roster);
    const second = await startMockDiscovery(roster);
    const client = await NanocachedClient.connect({
      addresses: [
        { host: "127.0.0.1", port: first.port },
        { host: "127.0.0.1", port: second.port },
      ],
    });
    await first.close();
    const silent = await silentServer(first.port);
    try {
      makeStale(client);
      await client.get("k");
      await waitFor(() => silent.accepted() === 1, "the refresh to reach discovery");

      await client.close();

      await waitFor(() => (client as any).nodeListRefresh === null, "the refresh to end");
      assert.equal(second.listCount(), 0);
    } finally {
      await Promise.all([silent.close(), second.close(), node.close()]);
    }
  });

  it("a putIfAbsent goes to the current primary", async () => {
    const old = await startMockNode();
    const current = await startMockNode();
    const discovery = await startMockDiscovery([{ name: "old", address: old.address }]);
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }] });
    try {
      discovery.setNodes([{ name: "current", address: current.address }]);
      makeStale(client);

      assert.equal(await client.putIfAbsent("k", "v"), true);

      assert.deepEqual([old.store.size, current.store.size], [0, 1]);
    } finally {
      await client.close();
      await Promise.all([discovery.close(), old.close(), current.close()]);
    }
  });

  it("a clear waits for the refresh and reaches a node that joined since", async () => {
    const node = await startMockNode();
    const joined = await startMockNode();
    const discovery = await startMockDiscovery([{ name: "n1", address: node.address }]);
    const client = await NanocachedClient.connect({ addresses: [{ host: "127.0.0.1", port: discovery.port }] });
    try {
      joined.store.set("k", Buffer.from("v"));
      discovery.setNodes([
        { name: "n1", address: node.address },
        { name: "joined", address: joined.address },
      ]);
      makeStale(client);

      await client.clearAll();

      assert.equal(joined.store.size, 0);
    } finally {
      await client.close();
      await Promise.all([discovery.close(), joined.close(), node.close()]);
    }
  });
});

describe("a backward wall-clock step (issue #2525)", () => {
  it("does not extend the reconnect cooldown, the staleness window or the idle time", async () => {
    const node = await startMockNode();
    const discovery = await startMockDiscovery([{ name: "n1", address: node.address }]);
    const client = await NanocachedClient.connect({
      addresses: [{ host: "127.0.0.1", port: discovery.port }],
      reconnectCooldownMs: 50,
    });
    const port = node.port;
    await node.close();
    await assert.rejects(client.get("k"));
    const revived = await startMockNode({ port });
    const connection = new Connection(new Socket());
    const realNow = Date.now;
    const clock = mock.method(Date, "now", () => realNow() - 3_600_000);
    try {
      await delay(100);
      assert.equal(await client.get("k"), null);
      assert.ok(connection.idleMs() >= 90, `idle for ${connection.idleMs()} ms`);

      const lists = discovery.listCount();
      (client as any).lastNodeListFetch -= 31_000;
      await client.get("k");
      await waitFor(() => discovery.listCount() === lists + 1, "the staleness refresh");
    } finally {
      clock.mock.restore();
      connection.close();
      await client.close();
      await Promise.all([discovery.close(), revived.close()]);
    }
  });
});
