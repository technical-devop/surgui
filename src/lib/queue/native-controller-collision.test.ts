// @ts-nocheck — exercised at runtime by node --test (type stripping).
// Collision-decision integration at the controller/UI boundary. Uses a fake
// invoke bridge; no daemon, no real token.
import { describe, it } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { NativeQueueController } from "./native-controller.ts";

const TEST_ENDPOINT = "http://127.0.0.1:9";
const TEST_TOKEN = "collision-test-token-red-002";
const URL_ONE = "https://example.com/one.iso";
const URL_TWO = "https://example.com/two.iso";
const ADMISSION_ID = "01234567-89ab-4cde-8fab-0123456789ab";

function makeInvoke(handler) {
  const calls = [];
  const invoke = async (command, args) => {
    calls.push({ command, args });
    if (command === "list_downloads_snapshot") {
      calls.push({ command: "list_downloads", args });
      const items = await handler("list_downloads", args);
      return { epoch: 1, streamSeq: 0, items };
    }
    return handler(command, args);
  };
  return { invoke, calls };
}

async function settle(n = 10) {
  for (let i = 0; i < n; i++) await Promise.resolve();
}

async function waitFor(predicate, label) {
  for (let i = 0; i < 400; i++) {
    if (predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 1));
  }
  throw new Error(`timed out waiting for ${label}`);
}

function withTimeout(promise, label, ms = 2000) {
  let timer = null;
  const timeout = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timed out waiting for ${label}`)), ms);
  });
  return Promise.race([promise, timeout]).finally(() => {
    if (timer !== null) clearTimeout(timer);
  });
}

function collisionReceipt(handle = "local-handle-1", filename = "one.iso") {
  return { status: "collision", collision: { handle, filename } };
}

describe("NativeQueueController destination collisions", () => {
  it("shows a prompt, applies one authoritative decision, and adopts the queued row", async () => {
    const row = {
      id: "q-1",
      name: "one.iso",
      status: "queued",
      bytesDone: 0,
      bytesTotal: 10,
      speedBps: 0,
      addedAt: 3,
    };
    const { invoke, calls } = makeInvoke((command, args) => {
      if (command === "connect_surge") return [];
      if (command === "add_download_with_options") return collisionReceipt();
      if (command === "resolve_download_collision") {
        assert.equal(args.handle, "local-handle-1");
        assert.equal(args.action, "download_anyway");
        return { status: "queued", id: "q-1", filename: "one.iso" };
      }
      if (command === "list_downloads") return [row];
      throw new Error(`unexpected command: ${command}`);
    });
    const c = new NativeQueueController(invoke, () => {}, 60_000);
    let batch = null;
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      batch = c.addBatch(URL_ONE, false);
      await waitFor(() => c.state.collision?.phase === "pending", "collision prompt");

      const prompt = c.state.collision;
      assert.equal(prompt.filename, "one.iso");
      assert.equal(prompt.handle, "local-handle-1");
      // The frontend only ever sees the local opaque handle; no bearer or
      // endpoint is present in the prompt or invocation arguments.
      assert.ok(!JSON.stringify(c.state).includes(TEST_TOKEN));
      assert.equal(c.resolveCollision("download_anyway"), true);
      // A second click cannot send another decision for the same handle.
      assert.equal(c.resolveCollision("replace"), false);

      const result = await batch;
      batch = null;
      assert.equal(result.results.length, 1);
      assert.equal(result.results[0].status, "queued");
      assert.equal(c.state.collision, null);
      assert.equal(c.state.addOutcome, "queued");

      const resolves = calls.filter((call) => call.command === "resolve_download_collision");
      assert.equal(resolves.length, 1);
      assert.ok(!JSON.stringify(resolves[0].args).includes(TEST_TOKEN));
      assert.ok(!JSON.stringify(resolves[0].args).includes(TEST_ENDPOINT));
      assert.equal(
        calls.filter((call) => call.command === "discard_download_collision").length,
        0,
        "a normal decision must not discard its own handle",
      );
    } finally {
      c.dispose();
      if (batch) await batch.catch(() => {});
    }
  });

  it("keeps a batch sequential across a collision and continues after cancel", async () => {
    const { invoke, calls } = makeInvoke((command, args) => {
      if (command === "connect_surge") return [];
      if (command === "add_download_with_options") {
        return args.url === URL_ONE
          ? collisionReceipt("h-one", "one.iso")
          : { status: "queued", id: "q-2" };
      }
      if (command === "resolve_download_collision") {
        assert.equal(args.handle, "h-one");
        assert.equal(args.action, "cancel");
        return { status: "cancelled" };
      }
      if (command === "list_downloads") return [];
      throw new Error(`unexpected command: ${command}`);
    });
    const c = new NativeQueueController(invoke, () => {}, 60_000);
    let batch = null;
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      batch = c.addBatch(`${URL_ONE}\n${URL_TWO}`, false);
      await waitFor(() => c.state.collision?.phase === "pending", "first collision prompt");
      assert.equal(c.resolveCollision("cancel"), true);
      const result = await batch;
      batch = null;

      assert.deepEqual(
        result.results.map((entry) => entry.status),
        ["cancelled", "queued"],
      );
      const order = calls.map((call) => call.command);
      assert.ok(
        order.indexOf("resolve_download_collision") <
          order.lastIndexOf("add_download_with_options"),
        "the second add must wait for the first decision",
      );
    } finally {
      c.dispose();
      if (batch) await batch.catch(() => {});
    }
  });

  it("fails a stale prompt safely when the connection epoch changes", async () => {
    const { invoke, calls } = makeInvoke((command) => {
      if (command === "connect_surge") return [];
      if (command === "add_download_with_options") return collisionReceipt("stale-1", "one.iso");
      if (command === "disconnect_surge") return undefined;
      if (command === "list_downloads") return [];
      throw new Error(`unexpected command: ${command}`);
    });
    const c = new NativeQueueController(invoke, () => {}, 60_000);
    let batch = null;
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      batch = c.addBatch(URL_ONE, false);
      await waitFor(() => c.state.collision?.phase === "pending", "collision prompt");
      await c.disconnect();
      await settle();
      assert.equal(c.state.collision, null);
      // A stale choice must not be forwarded after the epoch moved.
      assert.equal(c.resolveCollision("replace"), false);

      const result = await batch;
      batch = null;
      assert.ok(
        result.results.every((entry) => entry.status !== "queued"),
        "no stale decision may be reported as queued",
      );
      assert.equal(
        calls.filter((call) => call.command === "resolve_download_collision").length,
        0,
        "a stale handle must never reach the daemon",
      );
      const recoveries = c.drainBatchRecoveries();
      assert.ok(
        recoveries.some((recovery) =>
          recovery.results.some((entry) => entry.line === "Link 1"),
        ),
        "the abandoned link must remain recoverable with a generic ordinal label, never retried",
      );
      assert.ok(
        !JSON.stringify(recoveries.map((recovery) => recovery.results)).includes("example.com"),
        "the public recovery projection must not expose hosts or paths",
      );
    } finally {
      c.dispose();
      if (batch) await batch.catch(() => {});
    }
  });

  it("treats a lost decision POST as terminal and never retries", async () => {
    const { invoke, calls } = makeInvoke((command) => {
      if (command === "connect_surge") return [];
      if (command === "add_download_with_options") return collisionReceipt("lost-1", "one.iso");
      if (command === "resolve_download_collision") {
        return Promise.reject(new Error("CollisionUnconfirmed"));
      }
      if (command === "list_downloads") return [];
      throw new Error(`unexpected command: ${command}`);
    });
    const c = new NativeQueueController(invoke, () => {}, 60_000);
    let batch = null;
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      batch = c.addBatch(URL_ONE, false);
      await waitFor(() => c.state.collision?.phase === "pending", "collision prompt");
      assert.equal(c.resolveCollision("replace"), true);
      const result = await batch;
      batch = null;

      assert.equal(result.results[0].status, "ambiguous");
      assert.match(result.results[0].message, /not retried/i);
      assert.equal(c.state.collision?.phase, "error");
      assert.match(c.state.collision.error, /not retried/i);
      // The failed decision is terminal: resolving again must not send.
      assert.equal(c.resolveCollision("download_anyway"), false);
      assert.equal(
        calls.filter((call) => call.command === "resolve_download_collision").length,
        1,
      );
      c.dismissCollision();
      assert.equal(c.state.collision, null);
    } finally {
      c.dispose();
      if (batch) await batch.catch(() => {});
    }
  });

  it("reports a changed replace target without claiming success or retrying", async () => {
    const { invoke, calls } = makeInvoke((command) => {
      if (command === "connect_surge") return [];
      if (command === "add_download_with_options") return collisionReceipt("changed-1", "one.iso");
      if (command === "resolve_download_collision") return { status: "targetChanged" };
      if (command === "list_downloads") return [];
      throw new Error(`unexpected command: ${command}`);
    });
    const c = new NativeQueueController(invoke, () => {}, 60_000);
    let batch = null;
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      batch = c.addBatch(URL_ONE, false);
      await waitFor(() => c.state.collision?.phase === "pending", "collision prompt");
      assert.equal(c.resolveCollision("replace"), true);
      const result = await batch;
      batch = null;
      assert.equal(result.results[0].status, "failed");
      assert.match(result.results[0].message, /changed/i);
      assert.equal(c.state.collision, null);
      assert.equal(
        calls.filter((call) => call.command === "resolve_download_collision").length,
        1,
      );
    } finally {
      c.dispose();
      if (batch) await batch.catch(() => {});
    }
  });

  it("emits a cloned collision prompt through the real onChange subscription", async () => {
    const row = {
      id: "q-emit",
      name: "emit.iso",
      status: "queued",
      bytesDone: 0,
      bytesTotal: 10,
      speedBps: 0,
      addedAt: 4,
    };
    const { invoke } = makeInvoke((command, args) => {
      if (command === "connect_surge") return [];
      if (command === "add_download_with_options") {
        return collisionReceipt("emit-handle", "emit.iso");
      }
      if (command === "resolve_download_collision") {
        assert.equal(args.handle, "emit-handle");
        assert.equal(args.action, "download_anyway");
        return { status: "queued", id: "q-emit", filename: "emit.iso" };
      }
      if (command === "list_downloads") return [row];
      throw new Error(`unexpected command: ${command}`);
    });
    const seen = [];
    const c = new NativeQueueController(invoke, (snapshot) => seen.push(snapshot), 60_000);
    let batch = null;
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      batch = c.addBatch(URL_ONE, false);
      await waitFor(
        () => seen.some((snapshot) => snapshot.collision?.phase === "pending"),
        "emitted collision prompt",
      );

      const pendingSnapshot = seen.find(
        (snapshot) => snapshot.collision?.phase === "pending",
      )?.collision;
      assert.equal(pendingSnapshot.filename, "emit.iso");
      assert.equal(pendingSnapshot.handle, "emit-handle");
      assert.ok(
        !JSON.stringify(pendingSnapshot).includes(TEST_TOKEN),
        "the emitted prompt must never carry the bearer token",
      );

      // The subscriber receives a copy, so UI-local mutation cannot corrupt
      // the controller's decision state.
      pendingSnapshot.filename = "tampered.iso";
      assert.equal(c.state.collision.filename, "emit.iso");

      assert.equal(c.resolveCollision("download_anyway"), true);
      await waitFor(
        () => seen.some((snapshot) => snapshot.collision?.phase === "submitting"),
        "emitted submitting state",
      );
      const result = await batch;
      batch = null;
      assert.equal(result.results[0].status, "queued");
      assert.equal(
        seen[seen.length - 1].collision,
        null,
        "the terminal snapshot must clear the prompt",
      );
    } finally {
      c.dispose();
      // Do not await a batch that may still be waiting for a decision.
      if (batch) void batch.catch(() => {});
    }
  });

  it("fences a late old decision reply so a new prompt survives and resolves", async () => {
    let releaseOldDecision = null;
    const { invoke, calls } = makeInvoke((command, args) => {
      if (command === "connect_surge") return [];
      if (command === "add_download_with_options") {
        if (args.url === URL_ONE) return collisionReceipt("old-handle", "old.iso");
        if (args.url === URL_TWO) return collisionReceipt("new-handle", "new.iso");
        throw new Error(`unexpected add url: ${args.url}`);
      }
      if (command === "resolve_download_collision") {
        if (args.handle === "old-handle") {
          assert.equal(args.action, "replace");
          return new Promise((resolve) => {
            releaseOldDecision = () =>
              resolve({ status: "queued", id: "q-old", filename: "old.iso" });
          });
        }
        if (args.handle === "new-handle") {
          assert.equal(args.action, "download_anyway");
          return { status: "queued", id: "q-new", filename: "new.iso" };
        }
        throw new Error(`unexpected decision handle: ${args.handle}`);
      }
      if (command === "list_downloads") return [];
      throw new Error(`unexpected command: ${command}`);
    });
    const c = new NativeQueueController(invoke, () => {}, 60_000);
    let oldBatch = null;
    let newBatch = null;
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      oldBatch = c.addBatch(URL_ONE, false);
      await waitFor(
        () => c.state.collision?.phase === "pending" && c.state.collision.filename === "old.iso",
        "old collision prompt",
      );
      assert.equal(c.resolveCollision("replace"), true);
      await waitFor(
        () => calls.some(
          (call) =>
            call.command === "resolve_download_collision" &&
            call.args.handle === "old-handle",
        ),
        "old decision POST in flight",
      );
      assert.equal(typeof releaseOldDecision, "function");

      // Reconnect while the old decision POST has not been answered.
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      assert.equal(c.state.collision, null, "reconnect clears the old prompt");

      newBatch = c.addBatch(URL_TWO, false);
      await waitFor(
        () => c.state.collision?.phase === "pending" && c.state.collision.filename === "new.iso",
        "new collision prompt",
      );

      // Release the old, stale response only after the new prompt exists.
      releaseOldDecision();
      releaseOldDecision = null;
      const oldResult = await oldBatch;
      oldBatch = null;
      assert.equal(oldResult.results[0].status, "ambiguous");
      assert.equal(c.state.collision?.phase, "pending");
      assert.equal(c.state.collision.filename, "new.iso");

      assert.equal(c.resolveCollision("download_anyway"), true);
      const newResult = await newBatch;
      newBatch = null;
      assert.equal(newResult.results[0].status, "queued");
      assert.equal(c.state.collision, null);

      const decisions = calls.filter(
        (call) => call.command === "resolve_download_collision",
      );
      assert.deepEqual(
        decisions.map((call) => call.args.handle),
        ["old-handle", "new-handle"],
        "the late old reply must not be retried and the new decision must be sent once",
      );
    } finally {
      c.dispose();
      // These may still be waiting if an assertion failed before release.
      // Attach handlers without awaiting a promise that may never settle.
      if (oldBatch) void oldBatch.catch(() => {});
      if (newBatch) void newBatch.catch(() => {});
    }
  });

  it("settles a prompt that the onChange subscriber resolves synchronously", async () => {
    const { invoke, calls } = makeInvoke((command, args) => {
      if (command === "connect_surge") return [];
      if (command === "add_download_with_options") {
        return collisionReceipt("sync-resolve", "one.iso");
      }
      if (command === "resolve_download_collision") {
        assert.equal(args.handle, "sync-resolve");
        assert.equal(args.action, "download_anyway");
        return { status: "queued", id: "q-sync", filename: "one.iso" };
      }
      if (command === "list_downloads") return [];
      throw new Error(`unexpected command: ${command}`);
    });
    let c;
    let resolved = false;
    // The subscriber acts inside emit(), before applyCollisionDecision would
    // previously have installed its waiter. The prompt must already be
    // resolvable at that moment.
    c = new NativeQueueController(
      invoke,
      (snapshot) => {
        if (!resolved && snapshot.collision?.phase === "pending") {
          resolved = c.resolveCollision("download_anyway");
        }
      },
      60_000,
    );
    let batch = null;
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      batch = c.addBatch(URL_ONE, false);
      const result = await withTimeout(batch, "synchronous prompt resolve");
      batch = null;
      assert.equal(resolved, true, "the synchronous resolve must claim the prompt");
      assert.equal(result.results[0].status, "queued");
      assert.equal(c.state.collision, null);
      assert.equal(
        calls.filter((call) => call.command === "resolve_download_collision").length,
        1,
      );
    } finally {
      c.dispose();
      if (batch) void batch.catch(() => {});
    }
  });

  it("settles the batch when the onChange subscriber disposes during announce", async () => {
    const { invoke, calls } = makeInvoke((command) => {
      if (command === "connect_surge") return [];
      if (command === "add_download_with_options") {
        return collisionReceipt("sync-dispose", "one.iso");
      }
      if (command === "disconnect_surge") return undefined;
      if (command === "list_downloads") return [];
      throw new Error(`unexpected command: ${command}`);
    });
    let c;
    let disposed = false;
    c = new NativeQueueController(
      invoke,
      (snapshot) => {
        if (!disposed && snapshot.collision?.phase === "pending") {
          disposed = true;
          c.dispose();
        }
      },
      60_000,
    );
    let batch = null;
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      batch = c.addBatch(URL_ONE, false);
      const result = await withTimeout(batch, "synchronous dispose");
      batch = null;
      assert.equal(disposed, true);
      assert.equal(result.results[0].status, "unattempted");
      assert.equal(
        calls.filter((call) => call.command === "resolve_download_collision").length,
        0,
        "a disposed prompt must never send a decision",
      );
    } finally {
      if (batch) void batch.catch(() => {});
    }
  });

  it("settles ambiguous when the onChange subscriber reconnects during announce", async () => {
    const { invoke, calls } = makeInvoke((command) => {
      if (command === "connect_surge") return [];
      if (command === "add_download_with_options") {
        return collisionReceipt("sync-reconnect", "one.iso");
      }
      if (command === "list_downloads") return [];
      throw new Error(`unexpected command: ${command}`);
    });
    let c;
    let reconnecting = false;
    let reconnect = null;
    c = new NativeQueueController(
      invoke,
      (snapshot) => {
        if (!reconnecting && snapshot.collision?.phase === "pending") {
          reconnecting = true;
          // connect() advances the epoch and cancels the pending prompt
          // synchronously, before this emit returns.
          reconnect = c.connect(TEST_ENDPOINT, TEST_TOKEN);
        }
      },
      60_000,
    );
    let batch = null;
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      batch = c.addBatch(URL_ONE, false);
      const result = await withTimeout(batch, "synchronous reconnect");
      batch = null;
      assert.equal(reconnecting, true);
      assert.equal(result.results[0].status, "ambiguous");
      assert.equal(
        calls.filter((call) => call.command === "resolve_download_collision").length,
        0,
        "the superseded handle must never be sent to the replacement connection",
      );
      if (reconnect) await reconnect;
    } finally {
      c.dispose();
      if (batch) void batch.catch(() => {});
      if (reconnect) await reconnect.catch(() => {});
    }
  });

  it("fails an interactive-approval collision conflict closed without retrying", async () => {
    const { invoke, calls } = makeInvoke((command) => {
      if (command === "connect_surge") return [];
      if (command === "add_download_with_options") {
        // Rust BridgeError::CollisionApprovalUnsupported serializes camelCase.
        throw "collisionApprovalUnsupported";
      }
      if (command === "list_downloads") return [];
      throw new Error(`unexpected command: ${command}`);
    });
    const c = new NativeQueueController(invoke, () => {}, 60_000);
    let batch = null;
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      batch = c.addBatch(URL_ONE, false);
      const result = await batch;
      batch = null;
      assert.equal(result.results[0].status, "failed");
      assert.match(result.results[0].message, /interactive approval/i);
      assert.match(result.results[0].message, /collision protection/i);
      assert.match(result.results[0].message, /cannot be combined/i);
      assert.match(result.results[0].message, /nothing was queued/i);
      assert.ok(!JSON.stringify(result).includes(TEST_TOKEN));
      assert.ok(!JSON.stringify(c.state).includes(TEST_TOKEN));
      assert.equal(
        calls.filter((call) => call.command === "add_download_with_options").length,
        1,
        "the rejected add must not be retried",
      );
      assert.equal(
        calls.filter((call) => call.command === "resolve_download_collision").length,
        0,
        "no collision decision can be sent for a pre-admission rejection",
      );
    } finally {
      c.dispose();
      if (batch) void batch.catch(() => {});
    }
  });

  it("routes a no-hash single add through the collision-capable route", async () => {
    const row = {
      id: "q-nohash",
      name: "one.iso",
      status: "queued",
      bytesDone: 0,
      bytesTotal: 10,
      speedBps: 0,
      addedAt: 5,
    };
    const { invoke, calls } = makeInvoke((command, args) => {
      if (command === "start_managed_surge") return [];
      if (command === "reserve_correlated_admission") return { id: ADMISSION_ID };
      if (command === "release_correlated_admission") return undefined;
      if (command === "check_correlated_admission") return { advisory: true, status: "inconclusive" };
      if (command === "add_correlated_admission") {
        assert.deepEqual(args, { url: URL_ONE, id: ADMISSION_ID });
        return collisionReceipt("nohash-handle", "one.iso");
      }
      if (command === "resolve_download_collision") {
        assert.equal(args.handle, "nohash-handle");
        assert.equal(args.action, "download_anyway");
        return { status: "queued", id: "q-nohash", filename: "one.iso" };
      }
      if (command === "list_downloads") return [row];
      if (command === "add_download") {
        throw new Error("the legacy add route must never be used");
      }
      throw new Error(`unexpected command: ${command}`);
    });
    const c = new NativeQueueController(invoke, () => {}, 60_000);
    let pendingAdd = null;
    try {
      assert.equal(await c.startManaged(), true);
      pendingAdd = c.add(URL_ONE);
      await waitFor(() => c.state.collision?.phase === "pending", "no-hash collision prompt");
      assert.equal(c.state.collision.filename, "one.iso");
      assert.equal(c.resolveCollision("download_anyway"), true);

      assert.equal(await withTimeout(pendingAdd, "no-hash add"), true);
      pendingAdd = null;
      assert.equal(c.state.collision, null);
      assert.equal(
        calls.filter((call) => call.command === "add_download").length,
        0,
        "the no-hash controller add must not bypass the collision prompt",
      );
      assert.equal(
        calls.filter((call) => call.command === "add_correlated_admission").length,
        1,
      );
      assert.equal(calls.filter((call) => call.command === "reserve_correlated_admission").length, 1);
      assert.equal(calls.filter((call) => call.command === "release_correlated_admission").length, 1);
      assert.equal(calls.filter((call) => call.command === "resolve_download_collision").length, 1);
      assert.equal(calls.filter((call) => call.command === "check_correlated_admission").length, 0);
    } finally {
      c.dispose();
      if (pendingAdd) void pendingAdd.catch(() => {});
    }
  });

  it("fails a pending no-hash prompt closed when the UI cannot present it", async () => {
    const { invoke, calls } = makeInvoke((command) => {
      if (command === "start_managed_surge") return [];
      if (command === "reserve_correlated_admission") return { id: ADMISSION_ID };
      if (command === "release_correlated_admission") return undefined;
      if (command === "check_correlated_admission") return { advisory: true, status: "inconclusive" };
      if (command === "add_correlated_admission") return collisionReceipt("unsupported-1", "one.iso");
      if (command === "list_downloads") return [];
      throw new Error(`unexpected command: ${command}`);
    });
    const c = new NativeQueueController(invoke, () => {}, 60_000);
    let pendingAdd = null;
    try {
      assert.equal(await c.startManaged(), true);
      pendingAdd = c.add(URL_ONE);
      await waitFor(() => c.state.collision?.phase === "pending", "collision prompt");

      const message = "The page behind the prompt cannot be isolated from focus.";
      assert.equal(c.failCollision(message), true);
      // The waiter was claimed: no decision can be made or sent twice, and the
      // prompt is gone rather than left half-open.
      assert.equal(c.failCollision(message), false);
      assert.equal(c.resolveCollision("cancel"), false);
      assert.equal(c.state.collision, null);
      assert.equal(c.state.error, message, "a single add surfaces the useful error");
      assert.equal(c.dismissCollision(), undefined);

      assert.equal(
        await withTimeout(pendingAdd, "fail-closed no-hash add"),
        false,
        "the add must settle instead of hanging",
      );
      pendingAdd = null;
      assert.equal(
        calls.filter((call) => call.command === "resolve_download_collision").length,
        0,
        "failing closed must not send a decision",
      );
      const discards = calls.filter(
        (call) => call.command === "discard_download_collision",
      );
      assert.equal(discards.length, 1, "the unsupported handle is discarded once");
      assert.deepEqual(discards[0].args, { handle: "unsupported-1" });
      assert.equal(calls.filter((call) => call.command === "add_correlated_admission").length, 1);
      assert.equal(calls.filter((call) => call.command === "release_correlated_admission").length, 1);
    } finally {
      c.dispose();
      if (pendingAdd) void pendingAdd.catch(() => {});
    }
  });

  it("discards every repeated unsupported prompt without accumulating handles", async () => {
    let promptCount = 0;
    const { invoke, calls } = makeInvoke((command) => {
      if (command === "start_managed_surge") return [];
      if (command === "reserve_correlated_admission") return { id: ADMISSION_ID };
      if (command === "release_correlated_admission") return undefined;
      if (command === "check_correlated_admission") return { advisory: true, status: "inconclusive" };
      if (command === "add_correlated_admission") {
        promptCount += 1;
        return collisionReceipt(
          `unsupported-repeat-${promptCount}`,
          `file-${promptCount}.iso`,
        );
      }
      if (command === "discard_download_collision") return undefined;
      if (command === "list_downloads") return [];
      throw new Error(`unexpected command: ${command}`);
    });
    const c = new NativeQueueController(invoke, () => {}, 60_000);
    try {
      assert.equal(await c.startManaged(), true);
      for (let i = 1; i <= 4; i += 1) {
        const pendingAdd = c.add(URL_ONE);
        await waitFor(
          () => c.state.collision?.phase === "pending",
          `unsupported prompt ${i}`,
        );
        assert.equal(c.state.collision.handle, `unsupported-repeat-${i}`);
        assert.equal(c.failCollision("unsupported"), true);
        assert.equal(await withTimeout(pendingAdd, `failed add ${i}`), false);
        await waitFor(
          () =>
            calls.filter(
              (call) => call.command === "discard_download_collision",
            ).length === i,
          `discard ${i}`,
        );
        assert.equal(c.state.collision, null);
      }

      const discards = calls.filter(
        (call) => call.command === "discard_download_collision",
      );
      assert.deepEqual(
        discards.map((call) => call.args.handle),
        [
          "unsupported-repeat-1",
          "unsupported-repeat-2",
          "unsupported-repeat-3",
          "unsupported-repeat-4",
        ],
        "each failed prompt must discard exactly its own handle",
      );
      assert.equal(
        calls.filter((call) => call.command === "resolve_download_collision").length,
        0,
        "repeated unsupported prompts must never send a decision",
      );
      assert.equal(calls.filter((call) => call.command === "reserve_correlated_admission").length, 4);
      assert.equal(calls.filter((call) => call.command === "add_correlated_admission").length, 4);
      assert.equal(calls.filter((call) => call.command === "release_correlated_admission").length, 4);
      assert.equal(
        calls.filter((call) => call.command === "add_download").length,
        0,
        "no alternate add route may queue the abandoned filename",
      );
    } finally {
      c.dispose();
    }
  });

  it("fails a pending batch link closed with the useful error on the row", async () => {
    const { invoke, calls } = makeInvoke((command) => {
      if (command === "start_managed_surge") return [];
      if (command === "reserve_correlated_admission") return { id: ADMISSION_ID };
      if (command === "release_correlated_admission") return undefined;
      if (command === "check_correlated_admission") return { advisory: true, status: "inconclusive" };
      if (command === "add_correlated_admission") return collisionReceipt("unsupported-2", "one.iso");
      if (command === "list_downloads") return [];
      throw new Error(`unexpected command: ${command}`);
    });
    const c = new NativeQueueController(invoke, () => {}, 60_000);
    let batch = null;
    try {
      assert.equal(await c.startManaged(), true);
      batch = c.addBatch(URL_ONE, false);
      await waitFor(() => c.state.collision?.phase === "pending", "batch collision prompt");

      const message = "The page behind the prompt cannot be isolated from focus.";
      assert.equal(c.failCollision(message), true);
      const result = await withTimeout(batch, "fail-closed batch link");
      batch = null;

      assert.equal(result.results[0].status, "failed");
      assert.equal(result.results[0].message, message);
      assert.equal(c.state.collision, null);
      assert.equal(calls.filter((call) => call.command === "add_correlated_admission").length, 1);
      assert.equal(calls.filter((call) => call.command === "release_correlated_admission").length, 1);
      assert.equal(
        calls.filter((call) => call.command === "resolve_download_collision").length,
        0,
      );
    } finally {
      c.dispose();
      if (batch) void batch.catch(() => {});
    }
  });
});

const here = path.dirname(fileURLToPath(import.meta.url));

describe("collision dialog wiring", () => {
  it("App renders the dialog from controller state and routes the decision back", () => {
    const app = fs.readFileSync(path.join(here, "..", "App.svelte"), "utf8");
    assert.match(app, /import CollisionDialog from "\.\/CollisionDialog\.svelte";/);
    assert.match(app, /const collisionPrompt = \$derived\(snapshot\.collision \?\? null\);/);
    assert.match(app, /<CollisionDialog[\s\S]*prompt=\{collisionPrompt\}/);
    assert.match(app, /onchoose=\{handleCollisionChoose\}/);
    assert.match(app, /onunsupported=\{handleCollisionUnsupported\}/);
    assert.match(app, /ondismiss=\{handleCollisionDismiss\}/);
    assert.match(app, /controller\?\.resolveCollision\(action\);/);
    assert.match(app, /controller\?\.failCollision\(message\);/);
    assert.match(app, /controller\?\.dismissCollision\(\);/);
  });

  it("the fallback fails closed instead of presenting choices without inert", () => {
    const dialog = fs.readFileSync(path.join(here, "..", "CollisionDialog.svelte"), "utf8");
    assert.match(dialog, /inertDialogBackgroundResult/);
    assert.match(dialog, /if \(!result\.complete\)/);
    assert.match(dialog, /onunsupported\(COLLISION_FALLBACK_UNSUPPORTED_MESSAGE\)/);
    assert.match(dialog, /fallbackUnsupported = true/);
    assert.match(dialog, /restoreDialogBackground\(result\.inerted\)/);
    assert.match(dialog, /if \(open && fallbackUnsupported\) return;/);
  });

  it("the dialog is a labelled native modal with one-use, disabled and error states", () => {
    const dialog = fs.readFileSync(path.join(here, "..", "CollisionDialog.svelte"), "utf8");
    assert.match(dialog, /<dialog\b/);
    assert.match(dialog, /aria-labelledby="collision-title"/);
    assert.match(dialog, /aria-describedby="collision-desc"/);
    assert.match(dialog, /oncancel=\{handleCancel\}/);
    assert.match(dialog, /Download anyways/);
    assert.match(dialog, /Replace/);
    assert.match(dialog, /Cancel/);
    assert.match(dialog, /disabled=\{!pending\}/);
    assert.match(dialog, /role="alert"/);
    assert.match(dialog, /role="status"/);
    assert.match(dialog, /After download, rechecks the file\./);
    assert.match(dialog, /Stops if a change is detected/);
    assert.match(dialog, /keeps a backup beside it/);
    assert.doesNotMatch(
      dialog,
      /\.surge-backup-1/,
      "the dialog must not promise a specific backup name",
    );
    assert.match(dialog, /tabindex="-1"/);
    assert.match(dialog, /onkeydown=\{handleKeydown\}/);
  });
});
