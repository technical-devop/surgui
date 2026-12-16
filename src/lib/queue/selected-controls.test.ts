// @ts-nocheck — exercised at runtime by node --test (type stripping).
// Selected-item control orchestration tests. Fake port only; no daemon/UI.
import { describe, it } from "node:test";
import assert from "node:assert/strict";
import {
  MAX_SELECTED_CONTROL_BINDING_TOKEN_LENGTH,
  MAX_SELECTED_CONTROL_ID_LENGTH,
  MAX_SELECTED_CONTROL_ITEMS,
  runSelectedControl,
} from "./selected-controls.ts";

function makeGuard() {
  let held = false;
  let acquireCount = 0;
  let releaseCount = 0;
  const guard = {
    acquire() {
      if (held) throw new Error("busy");
      held = true;
      acquireCount += 1;
      return () => {
        if (!held) return;
        held = false;
        releaseCount += 1;
      };
    },
  };
  return {
    guard,
    isHeld: () => held,
    acquireCount: () => acquireCount,
    releaseCount: () => releaseCount,
  };
}

function makePort(handler = {}) {
  const calls = [];
  const connections = [];
  const port = {
    bind(connection) {
      calls.push({ kind: "bind", connection });
      if (Object.prototype.hasOwnProperty.call(handler, "bind")) {
        return handler.bind ? handler.bind(connection) : null;
      }
      return { epoch: connection.epoch, client: connection.client, token: "test-binding" };
    },
    isCurrent(connection) {
      calls.push({ kind: "isCurrent", connection });
      return handler.isCurrent ? handler.isCurrent(connection) : true;
    },
    async control(binding, action, id) {
      connections.push(binding);
      calls.push({ kind: "control", binding, action, id });
      if (handler.control) return handler.control(binding, action, id);
      return { acknowledged: true, action, id };
    },
    async reconcile(binding) {
      connections.push(binding);
      calls.push({ kind: "reconcile", binding });
      if (handler.reconcile) return handler.reconcile(binding);
      return { fresh: true };
    },
  };
  return { port, calls, connections };
}

function request(overrides = {}) {
  const client = overrides.client ?? {};
  const { client: _ignored, ...rest } = overrides;
  return {
    action: "pause",
    selectedIds: ["dl-1"],
    items: [
      { id: "dl-1", status: "active" },
      { id: "dl-2", status: "queued" },
      { id: "dl-3", status: "paused" },
    ],
    connection: { epoch: 7, client },
    port: makePort({}).port,
    guard: makeGuard().guard,
    ...rest,
  };
}

function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

// Capture real timer primitives before any test enables fake timers. The
// watchdog therefore bounds waits even while t.mock.timers controls setTimeout.
const REAL_SET_TIMEOUT = globalThis.setTimeout.bind(globalThis);
const REAL_CLEAR_TIMEOUT = globalThis.clearTimeout.bind(globalThis);
const REAL_SET_IMMEDIATE = globalThis.setImmediate.bind(globalThis);
const REAL_CLEAR_IMMEDIATE = globalThis.clearImmediate.bind(globalThis);

function withRealWatchdog(promise, label, timeoutMs = 2000) {
  let timer = null;
  const watchdog = new Promise((_resolve, reject) => {
    timer = REAL_SET_TIMEOUT(() => {
      reject(new Error(`bounded wait exceeded for ${label} after ${timeoutMs}ms`));
    }, timeoutMs);
  });
  return Promise.race([Promise.resolve(promise), watchdog]).finally(() => {
    if (timer !== null) REAL_CLEAR_TIMEOUT(timer);
  });
}

async function flushAsync() {
  // Bounded setImmediate ticks that never linger: each handle is cleared on
  // settlement/timeout, and only REAL_* primitives are used so Node test
  // timers (t.mock.timers) are undisturbed.
  for (const label of ["flushAsync pass 1", "flushAsync pass 2"]) {
    let immediate = null;
    let timer = null;
    try {
      const tick = new Promise((resolve) => {
        immediate = REAL_SET_IMMEDIATE(resolve);
      });
      const watchdog = new Promise((_resolve, reject) => {
        timer = REAL_SET_TIMEOUT(() => {
          reject(new Error(`bounded wait exceeded for ${label} after 2000ms`));
        }, 2000);
      });
      await Promise.race([tick, watchdog]);
    } finally {
      if (immediate !== null) REAL_CLEAR_IMMEDIATE(immediate);
      if (timer !== null) REAL_CLEAR_TIMEOUT(timer);
    }
  }
}

describe("selected control orchestration", () => {
  it("mixed pause state dispatches sequentially and reconciles fresh after the operation", async () => {
    const items = [
      { id: "a", status: "active" },
      { id: "b", status: "completed" },
      { id: "c", status: "queued" },
      { id: "d", status: "paused" },
      { id: "e", status: "failed" },
      { id: "f", status: "pausing" },
      { id: "g", status: "unknown" },
    ];
    let active = 0;
    let maxActive = 0;
    const sequence = [];
    const { port, calls } = makePort({
      async control(_connection, action, id) {
        active += 1;
        maxActive = Math.max(maxActive, active);
        sequence.push(`control:${id}`);
        await Promise.resolve();
        active -= 1;
        return { acknowledged: true, action, id };
      },
      reconcile() {
        sequence.push("reconcile");
        return { fresh: true };
      },
    });
    const summary = await runSelectedControl(
      request({
        action: "pause",
        selectedIds: ["a", "x", "a", "c", "d", "b", "e", "f", "g"],
        items,
        port,
      }),
    );

    assert.equal(maxActive, 1, "controls must be dispatched sequentially");
    const dispatched = calls.filter((c) => c.kind === "control");
    assert.deepEqual(
      dispatched.map((c) => c.id),
      ["a", "x", "c", "f", "g"],
      "hidden/missing rows and unknown status are eligible; paused/completed/failed are not",
    );
    assert.equal(calls.filter((c) => c.kind === "reconcile").length, 1);
    assert.equal(sequence.at(-1), "reconcile", "fresh reconcile must follow the last control");
    assert.equal(summary.status, "partial");
    assert.equal(summary.total, 8, "duplicate ids are deduped while order is preserved");
    assert.equal(summary.acknowledged, 5);
    assert.equal(summary.failed, 3);
    assert.equal(summary.unconfirmed, 0);
    assert.equal(summary.unattempted, 0);
    assert.equal(summary.reconciled, "done");
    assert.equal(summary.stale, false);

    const byId = new Map(summary.results.map((result) => [result.id, result]));
    assert.equal(byId.get("b").code, "ineligible");
    assert.equal(byId.get("d").code, "ineligible");
    assert.equal(byId.get("e").code, "ineligible");
    assert.equal(byId.get("x").status, "acknowledged");
  });

  it("freezes selection and item snapshot across later filter/list mutations", async () => {
    const gate = deferred();
    const selectedIds = ["a", "b"];
    const items = [
      { id: "a", status: "active" },
      { id: "b", status: "active" },
    ];
    const { port, calls } = makePort({
      async control(_connection, action, id) {
        if (id === "a") await gate.promise;
        return { acknowledged: true, action, id };
      },
    });
    const pending = runSelectedControl(
      request({
        selectedIds,
        items,
        port,
      }),
    );
    await Promise.resolve();

    selectedIds[0] = "mutated";
    selectedIds.push("c");
    items[0].status = "completed";
    items.push({ id: "d", status: "active" });

    gate.resolve();
    const summary = await pending;
    assert.deepEqual(
      calls.filter((c) => c.kind === "control").map((c) => c.id),
      ["a", "b"],
      "the operation must use the frozen selection, not the current filtered view",
    );
    assert.equal(summary.total, 2);
    assert.equal(summary.acknowledged, 2);
  });

  it("timeout is unconfirmed, stops the tail, reconciles once, and never retries", async () => {
    const { port, calls } = makePort({
      async control(_connection, action, id) {
        if (id === "b") throw "timeout";
        return { acknowledged: true, action, id };
      },
    });
    const summary = await runSelectedControl(
      request({
        selectedIds: ["a", "b", "c"],
        items: [
          { id: "a", status: "active" },
          { id: "b", status: "active" },
          { id: "c", status: "active" },
        ],
        port,
      }),
    );

    assert.deepEqual(
      calls.filter((c) => c.kind === "control").map((c) => c.id),
      ["a", "b"],
      "must stop after ambiguity and never retry or dispatch the tail",
    );
    assert.equal(calls.filter((c) => c.kind === "reconcile").length, 1);
    assert.equal(summary.status, "unconfirmed");
    assert.equal(summary.stopReason, "unconfirmed");
    assert.equal(summary.acknowledged, 1);
    assert.equal(summary.unconfirmed, 1);
    assert.equal(summary.unattempted, 1);
    assert.equal(summary.results[1].status, "unconfirmed");
    assert.equal(summary.results[2].status, "unattempted");
    assert.match(summary.message, /not retried automatically/i);
    assert.ok(!summary.message.includes("timeout"), "raw daemon error text never leaks");
  });

  it("duplicate ids dispatch once in frozen order", async () => {
    const { port, calls } = makePort({});
    const summary = await runSelectedControl(
      request({
        selectedIds: ["b", "a", "b", "a"],
        items: [
          { id: "a", status: "active" },
          { id: "b", status: "active" },
        ],
        port,
      }),
    );
    assert.deepEqual(
      calls.filter((c) => c.kind === "control").map((c) => c.id),
      ["b", "a"],
    );
    assert.equal(summary.total, 2);
    assert.equal(summary.acknowledged, 2);
  });

  it("reconnect epoch change stops, marks stale, skips reconcile, and emits no fresh success", async () => {
    let currentEpoch = 7;
    const { port, calls } = makePort({
      isCurrent(connection) {
        return connection.epoch === currentEpoch;
      },
      control(_connection, action, id) {
        if (id === "a") currentEpoch = 8;
        return { acknowledged: true, action, id };
      },
    });
    const summary = await runSelectedControl(
      request({
        selectedIds: ["a", "b", "c"],
        items: [
          { id: "a", status: "active" },
          { id: "b", status: "active" },
          { id: "c", status: "active" },
        ],
        connection: { epoch: 7, client: {} },
        port,
      }),
    );

    assert.deepEqual(
      calls.filter((c) => c.kind === "control").map((c) => c.id),
      ["a"],
      "no action may be sent on the replacement epoch",
    );
    assert.equal(calls.filter((c) => c.kind === "reconcile").length, 0);
    assert.equal(summary.stale, true);
    assert.equal(summary.stopReason, "connectionChanged");
    assert.notEqual(summary.status, "done");
    assert.equal(summary.results[0].status, "unconfirmed");
    assert.equal(summary.results[0].code, "connectionChanged");
    assert.equal(summary.results[1].status, "unattempted");
    assert.equal(summary.results[2].status, "unattempted");
  });

  it("client identity change at the same epoch is also stale", async () => {
    let currentClient = { name: "client-a" };
    const oldClient = currentClient;
    const { port, calls } = makePort({
      isCurrent(connection) {
        return connection.client === currentClient;
      },
      control(_connection, action, id) {
        currentClient = { name: "client-b" };
        return { acknowledged: true, action, id };
      },
    });
    const summary = await runSelectedControl(
      request({
        selectedIds: ["a", "b"],
        items: [
          { id: "a", status: "active" },
          { id: "b", status: "active" },
        ],
        connection: { epoch: 3, client: oldClient },
        port,
      }),
    );
    assert.equal(calls.filter((c) => c.kind === "control").length, 1);
    assert.equal(calls.filter((c) => c.kind === "reconcile").length, 0);
    assert.equal(summary.stale, true);
  });

  it("partial results continue after a definitive failure and reconcile once", async () => {
    const { port, calls } = makePort({
      async control(_connection, action, id) {
        if (id === "b") throw "unauthorized";
        return { acknowledged: true, action, id };
      },
    });
    const summary = await runSelectedControl(
      request({
        selectedIds: ["a", "b", "c"],
        items: [
          { id: "a", status: "active" },
          { id: "b", status: "active" },
          { id: "c", status: "active" },
        ],
        port,
      }),
    );
    assert.deepEqual(
      calls.filter((c) => c.kind === "control").map((c) => c.id),
      ["a", "b", "c"],
    );
    assert.equal(calls.filter((c) => c.kind === "reconcile").length, 1);
    assert.equal(summary.status, "partial");
    assert.equal(summary.acknowledged, 2);
    assert.equal(summary.failed, 1);
    assert.equal(summary.stopReason, null);
    assert.equal(summary.results[1].status, "failed");
    assert.equal(summary.results[1].code, "rejected");
  });

  it("not-connected mid-run stops the remaining selection", async () => {
    const { port, calls } = makePort({
      async control() {
        throw "notconnected";
      },
    });
    const summary = await runSelectedControl(
      request({
        selectedIds: ["a", "b"],
        items: [
          { id: "a", status: "active" },
          { id: "b", status: "active" },
        ],
        port,
      }),
    );
    assert.equal(calls.filter((c) => c.kind === "control").length, 1);
    assert.equal(summary.stopReason, "disconnected");
    assert.equal(summary.results[0].status, "failed");
    assert.equal(summary.results[0].code, "notConnected");
    assert.equal(summary.results[1].status, "unattempted");
  });

  it("removeRecord keep rejects unfinished entries before any IPC", async () => {
    const { port, calls } = makePort({});
    const summary = await runSelectedControl(
      request({
        action: "removeRecord",
        selectedIds: ["done", "active"],
        items: [
          { id: "done", status: "completed" },
          { id: "active", status: "active" },
        ],
        removal: { intent: "keep" },
        port,
      }),
    );
    assert.equal(calls.filter((c) => c.kind === "control").length, 0);
    assert.equal(calls.filter((c) => c.kind === "reconcile").length, 0);
    assert.equal(summary.status, "rejected");
    assert.equal(summary.stopReason, "unfinishedKeepRejected");
    assert.equal(summary.results[0].status, "unattempted");
    assert.equal(summary.results[1].status, "failed");
    assert.match(summary.message, /partial \.surge/i);
  });

  it("removeRecord keep dispatches completed entries and keeps their final files", async () => {
    const { port, calls } = makePort({});
    const summary = await runSelectedControl(
      request({
        action: "removeRecord",
        selectedIds: ["done"],
        items: [{ id: "done", status: "completed" }],
        removal: { intent: "keep" },
        port,
      }),
    );
    assert.deepEqual(
      calls.filter((c) => c.kind === "control").map((c) => c.id),
      ["done"],
    );
    assert.equal(summary.status, "done");
    assert.match(summary.results[0].message, /completed file is not removed/i);
    assert.equal(calls.filter((c) => c.kind === "reconcile").length, 1);
  });

  it("removeRecord recordOnly requires explicit partial-cleanup consent", async () => {
    const { port, calls } = makePort({});
    const summary = await runSelectedControl(
      request({
        action: "removeRecord",
        selectedIds: ["done", "paused"],
        items: [
          { id: "done", status: "completed" },
          { id: "paused", status: "paused" },
        ],
        removal: { intent: "recordOnly" },
        port,
      }),
    );
    assert.equal(calls.filter((c) => c.kind === "control").length, 0);
    assert.equal(calls.filter((c) => c.kind === "reconcile").length, 0);
    assert.equal(summary.status, "rejected");
    assert.equal(summary.stopReason, "partialCleanupConsentRequired");
    assert.equal(summary.results[0].status, "unattempted");
    assert.equal(summary.results[1].status, "failed");
  });

  it("removeRecord recordOnly with explicit consent discloses partial cleanup", async () => {
    const { port, calls } = makePort({});
    const summary = await runSelectedControl(
      request({
        action: "removeRecord",
        selectedIds: ["done", "active", "paused"],
        items: [
          { id: "done", status: "completed" },
          { id: "active", status: "active" },
          { id: "paused", status: "paused" },
        ],
        removal: { intent: "recordOnly", acknowledgePartialCleanup: true },
        port,
      }),
    );
    assert.deepEqual(
      calls.filter((c) => c.kind === "control").map((c) => c.id),
      ["done", "active", "paused"],
    );
    assert.equal(summary.status, "done");
    assert.equal(summary.acknowledged, 3);
    assert.equal(calls.filter((c) => c.kind === "reconcile").length, 1);
    assert.match(summary.results[0].message, /completed file is not removed/i);
    assert.match(summary.results[1].message, /partial \.surge/i);
    assert.match(summary.results[2].message, /partial \.surge/i);
    assert.match(summary.message, /partial \.surge/i);
  });

  it("removeRecord delete intent is explicitly unsupported and never dispatches /purge", async () => {
    const { port, calls } = makePort({});
    const summary = await runSelectedControl(
      request({
        action: "removeRecord",
        selectedIds: ["done"],
        items: [{ id: "done", status: "completed" }],
        removal: { intent: "delete" },
        port,
      }),
    );
    assert.equal(calls.filter((c) => c.kind === "control").length, 0);
    assert.equal(summary.status, "rejected");
    assert.equal(summary.stopReason, "deleteFilesUnsupported");
    assert.ok(!summary.message.toLowerCase().includes("/purge"));
  });

  it("unsupported stop/delete/purge actions are rejected without IPC", async () => {
    for (const action of ["stop", "delete", "purge", "deleteFiles"]) {
      const { port, calls } = makePort({});
      const summary = await runSelectedControl(
        request({ action, port }),
      );
      assert.equal(calls.filter((c) => c.kind === "control").length, 0);
      assert.equal(summary.status, "rejected");
      assert.equal(summary.stopReason, "invalidAction");
    }
  });

  it("selection bounds and invalid ids reject without IPC", async () => {
    const tooMany = Array.from(
      { length: MAX_SELECTED_CONTROL_ITEMS + 1 },
      (_value, index) => `id-${index}`,
    );
    const { port, calls } = makePort({});
    const summary = await runSelectedControl(
      request({ selectedIds: tooMany, port }),
    );
    assert.equal(summary.stopReason, "tooManySelected");
    assert.equal(summary.status, "rejected");
    assert.equal(calls.filter((c) => c.kind === "control").length, 0);

    for (const bad of ["", "x".repeat(MAX_SELECTED_CONTROL_ID_LENGTH + 1), 7]) {
      const invalid = await runSelectedControl(
        request({ selectedIds: [bad], port }),
      );
      assert.equal(invalid.stopReason, "invalidSelection");
      assert.equal(invalid.status, "rejected");
    }
  });

  it("all-ineligible pause does not dispatch or reconcile", async () => {
    const { port, calls } = makePort({});
    const summary = await runSelectedControl(
      request({
        selectedIds: ["done", "paused", "failed"],
        items: [
          { id: "done", status: "completed" },
          { id: "paused", status: "paused" },
          { id: "failed", status: "failed" },
        ],
        port,
      }),
    );
    assert.equal(calls.filter((c) => c.kind === "control").length, 0);
    assert.equal(calls.filter((c) => c.kind === "reconcile").length, 0);
    assert.equal(summary.stopReason, "noEligibleItems");
    assert.equal(summary.failed, 3);
    assert.match(summary.message, /no selected downloads were eligible/i);
  });

  it("abort during an in-flight request marks it unconfirmed, stops the tail, cleans up listener, and reconciles", async () => {
    const gate = deferred();
    const signal = makeAbortSignal();
    const { port, calls } = makePort({
      control() {
        return gate.promise;
      },
    });
    const pending = runSelectedControl(
      request({
        selectedIds: ["a", "b"],
        items: [
          { id: "a", status: "active" },
          { id: "b", status: "active" },
        ],
        port,
        signal,
      }),
    );
    await Promise.resolve();
    await Promise.resolve();
    assert.equal(signal.listenerCount(), 1);
    signal.abort();
    const summary = await pending;
    gate.resolve();

    assert.equal(signal.listenerCount(), 0, "abort listener must be removed");
    assert.equal(calls.filter((c) => c.kind === "control").length, 1);
    assert.equal(calls.filter((c) => c.kind === "reconcile").length, 1);
    assert.equal(summary.stopReason, "aborted");
    assert.equal(summary.results[0].status, "unconfirmed");
    assert.equal(summary.results[1].status, "unattempted");
  });

  it("normal completion and preflight rejection both leave no abort listener behind", async () => {
    const signal = makeAbortSignal();
    const { port } = makePort({});
    const ok = await runSelectedControl(request({ port, signal }));
    assert.equal(ok.status, "done");
    assert.equal(signal.listenerCount(), 0);
    assert.equal(signal.addCount, 1);
    assert.equal(signal.removeCount, 1);

    const rejectedSignal = makeAbortSignal();
    const rejected = await runSelectedControl(
      request({
        action: "removeRecord",
        removal: { intent: "delete" },
        port,
        signal: rejectedSignal,
      }),
    );
    assert.equal(rejected.status, "rejected");
    assert.equal(rejectedSignal.listenerCount(), 0);
    assert.equal(rejectedSignal.addCount, 0);
  });

  it("already-aborted signal dispatches nothing", async () => {
    const signal = makeAbortSignal();
    signal.abort();
    const { port, calls } = makePort({});
    const summary = await runSelectedControl(request({ port, signal }));
    assert.equal(calls.filter((c) => c.kind === "control").length, 0);
    assert.equal(calls.filter((c) => c.kind === "reconcile").length, 0);
    assert.equal(summary.stopReason, "aborted");
    assert.equal(summary.results[0].status, "unattempted");
    assert.equal(signal.listenerCount(), 0);
  });

  it("positive multi-item pause reaches done while holding and releasing the shared operation lock", async () => {
    const lock = makeGuard();
    const heldDuringControl = [];
    const { port, calls } = makePort({
      control(_connection, action, id) {
        heldDuringControl.push(lock.isHeld());
        return { acknowledged: true, action, id };
      },
    });
    const summary = await runSelectedControl(
      request({
        selectedIds: ["a", "b", "c"],
        items: [
          { id: "a", status: "active" },
          { id: "b", status: "queued" },
          { id: "c", status: "pausing" },
        ],
        port,
        guard: lock.guard,
      }),
    );
    assert.equal(summary.status, "done");
    assert.equal(summary.total, 3);
    assert.equal(summary.acknowledged, 3);
    assert.equal(summary.failed, 0);
    assert.equal(summary.unconfirmed, 0);
    assert.equal(summary.unattempted, 0);
    assert.equal(summary.stopReason, null);
    assert.equal(summary.reconciled, "done");
    assert.equal(summary.stale, false);
    assert.deepEqual(
      calls.filter((c) => c.kind === "control").map((c) => c.id),
      ["a", "b", "c"],
    );
    assert.equal(calls.filter((c) => c.kind === "reconcile").length, 1);
    assert.deepEqual(heldDuringControl, [true, true, true]);
    assert.equal(lock.acquireCount(), 1);
    assert.equal(lock.releaseCount(), 1);
    assert.equal(lock.isHeld(), false);
  });

  it("reconcile error keeps partial action results and reports a non-fresh follow-up", async () => {
    const { port, calls } = makePort({
      async control(_connection, action, id) {
        if (id === "b") throw "unauthorized";
        return { acknowledged: true, action, id };
      },
      async reconcile() {
        throw new Error("refresh already in progress");
      },
    });
    const summary = await runSelectedControl(
      request({
        selectedIds: ["a", "b", "c"],
        items: [
          { id: "a", status: "active" },
          { id: "b", status: "active" },
          { id: "c", status: "active" },
        ],
        port,
      }),
    );
    assert.equal(summary.status, "partial");
    assert.equal(summary.acknowledged, 2);
    assert.equal(summary.failed, 1);
    assert.equal(summary.stopReason, null);
    assert.equal(summary.reconciled, "failed");
    assert.match(summary.message, /not confirmed; refresh the queue later/i);
    assert.ok(!summary.message.includes("reconciled with a fresh read"));
    assert.equal(calls.filter((c) => c.kind === "control").length, 3);
    assert.equal(calls.filter((c) => c.kind === "reconcile").length, 1);
  });

  it("reconcile outcome that is not explicitly fresh is never labeled fresh", async () => {
    const { port } = makePort({
      reconcile() {
        return { fresh: false };
      },
    });
    const summary = await runSelectedControl(
      request({
        selectedIds: ["a", "b"],
        items: [
          { id: "a", status: "active" },
          { id: "b", status: "active" },
        ],
        port,
      }),
    );
    assert.equal(summary.status, "done");
    assert.equal(summary.acknowledged, 2);
    assert.equal(summary.reconciled, "failed");
    assert.match(summary.message, /refresh the queue later/i);
    assert.ok(!summary.message.includes("reconciled with a fresh read"));
  });

  it("missing or mismatched backend binding rejects strongly before any IPC", async () => {
    const variants = [
      { bind: null },
      { bind: (connection) => ({ epoch: connection.epoch, client: connection.client, token: "" }) },
      {
        bind: (connection) => ({
          epoch: connection.epoch,
          client: connection.client,
          token: "t".repeat(MAX_SELECTED_CONTROL_BINDING_TOKEN_LENGTH + 1),
        }),
      },
      { bind: (connection) => ({ epoch: connection.epoch + 1, client: connection.client, token: "t" }) },
      { bind: (connection) => ({ epoch: connection.epoch, client: { other: true }, token: "t" }) },
    ];
    for (const variant of variants) {
      const { port, calls } = makePort(variant);
      const summary = await runSelectedControl(
        request({
          selectedIds: ["a", "b"],
          items: [
            { id: "a", status: "active" },
            { id: "b", status: "active" },
          ],
          port,
        }),
      );
      assert.equal(summary.status, "rejected");
      assert.equal(summary.stopReason, "backendBindingUnsupported");
      assert.equal(summary.dispatched, false);
      assert.equal(summary.reconciled, "skipped");
      assert.match(summary.message, /unsupported/i);
      assert.equal(calls.filter((c) => c.kind === "control").length, 0);
      assert.equal(calls.filter((c) => c.kind === "reconcile").length, 0);
    }

    const missing = makePort({});
    const { bind: _unusedBind, ...barePort } = missing.port;
    const summary = await runSelectedControl(request({ port: barePort }));
    assert.equal(summary.status, "rejected");
    assert.equal(summary.stopReason, "backendBindingUnsupported");
    assert.equal(missing.calls.filter((c) => c.kind === "control").length, 0);
    assert.equal(missing.calls.filter((c) => c.kind === "reconcile").length, 0);
  });

  it("dispatch deadline marks the item unconfirmed, ignores a late ack during reconciliation, and never retries", async () => {
    const controlGate = deferred();
    const reconcileGate = deferred();
    const reconcileStarted = deferred();
    const { port, calls } = makePort({
      control() {
        return controlGate.promise;
      },
      reconcile() {
        reconcileStarted.resolve();
        return reconcileGate.promise;
      },
    });
    const pending = runSelectedControl(
      request({
        selectedIds: ["a", "b"],
        items: [
          { id: "a", status: "active" },
          { id: "b", status: "active" },
        ],
        port,
        controlTimeoutMs: 5,
      }),
    );
    pending.catch(() => {});
    try {
      await withRealWatchdog(reconcileStarted.promise, "reconcile started");
      controlGate.resolve({ acknowledged: true, action: "pause", id: "a" });
      await Promise.resolve();
      reconcileGate.resolve({ fresh: true });
      const summary = await pending;

      assert.equal(summary.status, "unconfirmed");
      assert.equal(summary.stopReason, "timeout");
      assert.equal(summary.acknowledged, 0);
      assert.equal(summary.unconfirmed, 1);
      assert.equal(summary.unattempted, 1);
      assert.equal(summary.results[0].status, "unconfirmed");
      assert.equal(summary.results[0].code, "timeout");
      assert.equal(summary.results[1].status, "unattempted");
      assert.equal(calls.filter((c) => c.kind === "control").length, 1);
      assert.equal(calls.filter((c) => c.kind === "reconcile").length, 1);
      assert.match(summary.message, /not retried automatically/i);
      assert.match(summary.message, /refresh the queue later/i);
    } finally {
      controlGate.resolve({ acknowledged: true, action: "pause", id: "a" });
      reconcileGate.resolve({ fresh: true });
    }
  });

  it("reconcile deadline reports a failed fresh follow-up without claiming fresh reconciliation", async () => {
    const reconcileGate = deferred();
    const { port, calls } = makePort({
      reconcile() {
        return reconcileGate.promise;
      },
    });
    const summary = await runSelectedControl(
      request({
        selectedIds: ["a", "b"],
        items: [
          { id: "a", status: "active" },
          { id: "b", status: "active" },
        ],
        port,
        reconcileTimeoutMs: 5,
      }),
    );
    assert.equal(summary.status, "done");
    assert.equal(summary.acknowledged, 2);
    assert.equal(summary.reconciled, "failed");
    assert.equal(summary.stale, false);
    assert.match(summary.message, /not confirmed; refresh the queue later/i);
    assert.equal(calls.filter((c) => c.kind === "control").length, 2);
    assert.equal(calls.filter((c) => c.kind === "reconcile").length, 1);
    reconcileGate.resolve({ fresh: true });
  });

  it("backend superseded rejection after an advisory current check stops the tail as stale and unconfirmed", async () => {
    const { port, calls } = makePort({
      isCurrent() {
        return true;
      },
      async control() {
        throw "superseded";
      },
    });
    const summary = await runSelectedControl(
      request({
        selectedIds: ["a", "b", "c"],
        items: [
          { id: "a", status: "active" },
          { id: "b", status: "active" },
          { id: "c", status: "active" },
        ],
        port,
      }),
    );
    assert.equal(summary.status, "unconfirmed");
    assert.equal(summary.stale, true);
    assert.equal(summary.stopReason, "connectionChanged");
    assert.equal(summary.results[0].status, "unconfirmed");
    assert.equal(summary.results[0].code, "connectionChanged");
    assert.equal(summary.results[1].status, "unattempted");
    assert.equal(summary.results[2].status, "unattempted");
    assert.equal(calls.filter((c) => c.kind === "control").length, 1);
    assert.equal(calls.filter((c) => c.kind === "reconcile").length, 0);
    assert.notEqual(summary.status, "done");
  });

  it("abort retains unconfirmed even when reconciliation returns early and a late ack arrives", async () => {
    const controlGate = deferred();
    const reconcileGate = deferred();
    const signal = makeAbortSignal();
    const { port, calls } = makePort({
      control() {
        return controlGate.promise;
      },
      reconcile() {
        return reconcileGate.promise;
      },
    });
    const pending = runSelectedControl(
      request({
        selectedIds: ["a", "b"],
        items: [
          { id: "a", status: "active" },
          { id: "b", status: "active" },
        ],
        port,
        signal,
      }),
    );
    await Promise.resolve();
    await Promise.resolve();
    signal.abort();
    await Promise.resolve();
    controlGate.resolve({ acknowledged: true, action: "pause", id: "a" });
    reconcileGate.resolve({ fresh: true });
    const summary = await pending;

    assert.equal(summary.status, "unconfirmed");
    assert.equal(summary.stopReason, "aborted");
    assert.equal(summary.acknowledged, 0);
    assert.equal(summary.unconfirmed, 1);
    assert.equal(summary.unattempted, 1);
    assert.equal(summary.results[0].status, "unconfirmed");
    assert.equal(summary.results[1].status, "unattempted");
    assert.equal(calls.filter((c) => c.kind === "control").length, 1);
    assert.equal(calls.filter((c) => c.kind === "reconcile").length, 1);
    assert.match(summary.message, /refresh the queue later/i);
    assert.equal(signal.listenerCount(), 0);
  });

  it("resolved control without an exact explicit server acknowledgment is unconfirmed, never done", async () => {
    const badAcks = [
      undefined,
      null,
      { acknowledged: false, action: "pause", id: "a" },
      { acknowledged: true, action: "removeRecord", id: "a" },
      { acknowledged: true, action: "pause", id: "other" },
    ];
    for (const ack of badAcks) {
      const { port, calls } = makePort({
        async control() {
          return ack;
        },
      });
      const summary = await runSelectedControl(
        request({
          selectedIds: ["a", "b"],
          items: [
            { id: "a", status: "active" },
            { id: "b", status: "active" },
          ],
          port,
        }),
      );
      assert.equal(summary.status, "unconfirmed");
      assert.equal(summary.stopReason, "unconfirmed");
      assert.equal(summary.acknowledged, 0);
      assert.equal(summary.unconfirmed, 1);
      assert.equal(summary.unattempted, 1);
      assert.equal(summary.results[0].code, "missingAcknowledgement");
      assert.equal(calls.filter((c) => c.kind === "control").length, 1);
      assert.notEqual(summary.status, "done");
    }
  });

  it("requires a shared operation lock and rejects when the lock is unavailable", async () => {
    const { port, calls } = makePort({});
    const missingGuard = await runSelectedControl(
      request({ port, guard: null }),
    );
    assert.equal(missingGuard.status, "rejected");
    assert.equal(missingGuard.stopReason, "operationLockRequired");
    assert.equal(missingGuard.dispatched, false);
    assert.match(missingGuard.message, /lock is required/i);
    assert.equal(calls.filter((c) => c.kind === "control").length, 0);
    assert.equal(calls.filter((c) => c.kind === "reconcile").length, 0);

    const held = makeGuard();
    const release = held.guard.acquire();
    const busyPort = makePort({});
    const busy = await runSelectedControl(
      request({ port: busyPort.port, guard: held.guard }),
    );
    assert.equal(busy.status, "rejected");
    assert.equal(busy.stopReason, "operationLockUnavailable");
    assert.equal(busy.dispatched, false);
    assert.equal(busyPort.calls.filter((c) => c.kind === "control").length, 0);
    assert.equal(busyPort.calls.filter((c) => c.kind === "reconcile").length, 0);
    release();
    assert.equal(held.isHeld(), false);
  });

  it("request-level maxItems bound rejects excess selection before binding or IPC", async () => {
    const { port, calls } = makePort({});
    const summary = await runSelectedControl(
      request({
        selectedIds: ["a", "b", "c"],
        items: [
          { id: "a", status: "active" },
          { id: "b", status: "active" },
          { id: "c", status: "active" },
        ],
        port,
        maxItems: 2,
      }),
    );
    assert.equal(summary.status, "rejected");
    assert.equal(summary.stopReason, "tooManySelected");
    assert.equal(summary.dispatched, false);
    assert.equal(calls.filter((c) => c.kind === "control").length, 0);
    assert.equal(calls.filter((c) => c.kind === "reconcile").length, 0);
  });

  it("keep does not promise file preservation when frozen ids are not stable record identity", async () => {
    const { port } = makePort({});
    const summary = await runSelectedControl(
      request({
        action: "removeRecord",
        selectedIds: ["done"],
        items: [{ id: "done", status: "completed" }],
        removal: { intent: "keep" },
        port,
      }),
    );
    assert.equal(summary.status, "done");
    assert.match(summary.results[0].message, /not stable record identity/i);
    assert.match(summary.results[0].message, /completed file is not removed/i);
    assert.match(summary.results[0].message, /replacement record/i);
  });

  it(
    "PROPOSED safety requirement (not current contract): control timeout returns a bounded unconfirmed summary but keeps the shared fence poisoned until the late control settles",
    { timeout: 5000 },
    async (t) => {
      t.mock.timers.enable({ apis: ["setTimeout"] });
      t.after(() => {
        t.mock.timers.reset();
      });
      // PROPOSED stronger contract: the UI summary may return bounded
      // unconfirmed, but the shared queue-mutation fence must stay
      // poisoned/held while the real underlying control is still unresolved
      // (or until a safe owner explicitly recovers it). A timeout does not
      // cancel the side effect, and a fresh reconcile that finishes before a
      // late mutation must not automatically unlock the fence.
      const lock = makeGuard();
      const controlGate = deferred();
      let controlSettled = false;
      const firstPort = makePort({
        control() {
          return controlGate.promise.finally(() => {
            controlSettled = true;
          });
        },
        reconcile() {
          return Promise.resolve({ fresh: true });
        },
      });
      const firstPending = runSelectedControl(
        request({
          selectedIds: ["a"],
          items: [{ id: "a", status: "active" }],
          port: firstPort.port,
          guard: lock.guard,
          controlTimeoutMs: 10,
        }),
      );
      firstPending.catch(() => {});
      let firstSummary = null;
      try {
        await flushAsync();
        assert.equal(
          firstPort.calls.filter((call) => call.kind === "control").length,
          1,
        );
        assert.equal(controlSettled, false);
        t.mock.timers.tick(10);
        await flushAsync();

        firstSummary = await withRealWatchdog(
          firstPending,
          "control timeout summary",
        );
        assert.equal(firstSummary.status, "unconfirmed");
        assert.equal(firstSummary.stopReason, "timeout");
        assert.equal(firstSummary.acknowledged, 0);
        assert.equal(firstSummary.unconfirmed, 1);
        assert.equal(firstSummary.results[0].status, "unconfirmed");
        assert.equal(firstSummary.results[0].code, "timeout");
        assert.equal(firstSummary.reconciled, "done");
        assert.equal(
          controlSettled,
          false,
          "a timeout summary must not cancel or settle the underlying control",
        );
        assert.equal(
          lock.isHeld(),
          true,
          "PROPOSED safety requirement: the shared fence must stay poisoned/held while the timed-out control is unresolved, even after an early fresh reconcile",
        );
        assert.equal(lock.acquireCount(), 1);
        const heldBeforeSecondControl = lock.isHeld();

        const secondPort = makePort({});
        const secondSummary = await withRealWatchdog(
          runSelectedControl(
            request({
              selectedIds: ["b"],
              items: [{ id: "b", status: "active" }],
              port: secondPort.port,
              guard: lock.guard,
            }),
          ),
          "second mutation while late control pending",
        );
        assert.equal(
          heldBeforeSecondControl,
          true,
          "fake guard must already be held before the overlapping second attempt while the timed-out control is unresolved",
        );
        assert.equal(
          secondSummary.status,
          "rejected",
          "the second selected mutation must stay blocked while the first control is unresolved",
        );
        assert.equal(secondSummary.stopReason, "operationLockUnavailable");
        assert.equal(secondSummary.dispatched, false);
        assert.equal(
          secondPort.calls.filter((call) => call.kind === "control").length,
          0,
          "no overlapping control dispatch is allowed",
        );
        assert.equal(
          secondPort.calls.filter((call) => call.kind === "reconcile").length,
          0,
          "a rejected second mutation must not run a fresh reconcile",
        );
        assert.equal(
          lock.isHeld(),
          true,
          "fake guard must remain held after the overlapping second attempt while the timed-out control is unresolved",
        );
        assert.equal(lock.acquireCount(), 1);
      } finally {
        controlGate.resolve({ acknowledged: true, action: "pause", id: "a" });
      }

      await flushAsync();
      assert.equal(controlSettled, true);
      assert.equal(
        firstPort.calls.filter((call) => call.kind === "control").length,
        1,
        "the timed-out original control is never retried",
      );
      assert.equal(
        firstPort.calls.filter((call) => call.kind === "reconcile").length,
        1,
      );
      assert.equal(
        lock.isHeld(),
        false,
        "PROPOSED safety requirement: the fence is released only after the real operation settles",
      );
      assert.equal(lock.releaseCount(), 1);
    },
  );

  it(
    "PROPOSED safety requirement (not current contract): reconcile timeout returns a bounded failed-reconcile summary but keeps the shared fence poisoned until the late reconcile settles",
    { timeout: 5000 },
    async (t) => {
      t.mock.timers.enable({ apis: ["setTimeout"] });
      t.after(() => {
        t.mock.timers.reset();
      });
      // Same PROPOSED stronger contract for a timed-out reconcile: the
      // summary may report the follow-up as not fresh, but the underlying
      // reconcile is still running, so the shared fence must stay
      // poisoned/held until it settles (or a safe owner explicitly recovers).
      const lock = makeGuard();
      const reconcileGate = deferred();
      const reconcileStarted = deferred();
      let reconcileSettled = false;
      const firstPort = makePort({
        control(_connection, action, id) {
          return Promise.resolve({ acknowledged: true, action, id });
        },
        reconcile() {
          reconcileStarted.resolve();
          return reconcileGate.promise.finally(() => {
            reconcileSettled = true;
          });
        },
      });
      const firstPending = runSelectedControl(
        request({
          selectedIds: ["a"],
          items: [{ id: "a", status: "active" }],
          port: firstPort.port,
          guard: lock.guard,
          reconcileTimeoutMs: 10,
        }),
      );
      firstPending.catch(() => {});
      let firstSummary = null;
      try {
        await withRealWatchdog(reconcileStarted.promise, "reconcile started");
        assert.equal(reconcileSettled, false);
        t.mock.timers.tick(10);
        await flushAsync();

        firstSummary = await withRealWatchdog(
          firstPending,
          "reconcile timeout summary",
        );
        assert.equal(firstSummary.status, "done");
        assert.equal(firstSummary.acknowledged, 1);
        assert.equal(firstSummary.reconciled, "failed");
        assert.equal(firstSummary.stale, false);
        assert.match(
          firstSummary.message,
          /not confirmed; refresh the queue later/i,
        );
        assert.ok(!firstSummary.message.includes("reconciled with a fresh read"));
        assert.equal(
          reconcileSettled,
          false,
          "a reconcile timeout must not cancel or settle the underlying reconcile",
        );
        assert.equal(
          lock.isHeld(),
          true,
          "PROPOSED safety requirement: the shared fence must stay poisoned/held while the timed-out reconcile is unresolved",
        );
        assert.equal(lock.acquireCount(), 1);
        const heldBeforeSecondReconcile = lock.isHeld();

        const secondPort = makePort({});
        const secondSummary = await withRealWatchdog(
          runSelectedControl(
            request({
              selectedIds: ["b"],
              items: [{ id: "b", status: "active" }],
              port: secondPort.port,
              guard: lock.guard,
            }),
          ),
          "second mutation while late reconcile pending",
        );
        assert.equal(
          heldBeforeSecondReconcile,
          true,
          "fake guard must already be held before the overlapping second attempt while the timed-out reconcile is unresolved",
        );
        assert.equal(
          secondSummary.status,
          "rejected",
          "the second selected mutation must stay blocked while the first reconcile is unresolved",
        );
        assert.equal(secondSummary.stopReason, "operationLockUnavailable");
        assert.equal(secondSummary.dispatched, false);
        assert.equal(
          secondPort.calls.filter((call) => call.kind === "control").length,
          0,
        );
        assert.equal(
          secondPort.calls.filter((call) => call.kind === "reconcile").length,
          0,
        );
        assert.equal(
          lock.isHeld(),
          true,
          "fake guard must remain held after the overlapping second attempt while the timed-out reconcile is unresolved",
        );
        assert.equal(lock.acquireCount(), 1);
      } finally {
        reconcileGate.resolve({ fresh: true });
      }

      await flushAsync();
      assert.equal(reconcileSettled, true);
      assert.equal(
        firstPort.calls.filter((call) => call.kind === "control").length,
        1,
      );
      assert.equal(
        firstPort.calls.filter((call) => call.kind === "reconcile").length,
        1,
      );
      assert.equal(
        lock.isHeld(),
        false,
        "PROPOSED safety requirement: the fence is released only after the real reconcile settles",
      );
      assert.equal(lock.releaseCount(), 1);
    },
  );

  // Do not model a fake `{ code: "unauthorized" }` typed rejection: the Rust
  // adapter serializes known errors as strings. These variants assert only
  // that arbitrary wrapper text mentioning a known token must remain
  // ambiguous, and are registered independently so both are reported.
  const arbitraryErrorVariants = [
    {
      name: "string text mentioning notconnected",
      makeError: () => "upstream wrapper reported notconnected",
    },
    {
      name: "Error text mentioning unauthorized",
      makeError: () => new Error("proxy said unauthorized while reading the response"),
    },
  ];
  for (const variant of arbitraryErrorVariants) {
    it(
      `PROPOSED rejection-classification safety requirement: arbitrary ${variant.name} stays ambiguous and stops later dispatch`,
      async () => {
        const err = variant.makeError();
        const { port, calls } = makePort({
          async control(_connection, action, id) {
            if (id === "a") throw err;
            return { acknowledged: true, action, id };
          },
        });
        const summary = await runSelectedControl(
          request({
            selectedIds: ["a", "b"],
            items: [
              { id: "a", status: "active" },
              { id: "b", status: "active" },
            ],
            port,
          }),
        );
        assert.equal(
          summary.results[0].status,
          "unconfirmed",
          `arbitrary error ${String(err)} must remain ambiguous`,
        );
        assert.equal(summary.results[0].code, "ambiguous");
        assert.equal(summary.status, "unconfirmed");
        assert.equal(summary.stopReason, "unconfirmed");
        assert.equal(summary.results[1].status, "unattempted");
        assert.equal(
          calls.filter((call) => call.kind === "control").length,
          1,
          "ambiguous arbitrary errors must stop later dispatch",
        );
      },
    );
  }

  it("partial results with a failed reconcile emit the refresh-later warning", async () => {
    const { port, calls } = makePort({
      async control(_connection, action, id) {
        if (id === "b") throw "unauthorized";
        return { acknowledged: true, action, id };
      },
      async reconcile() {
        throw new Error("read joined an existing refresh");
      },
    });
    const summary = await runSelectedControl(
      request({
        selectedIds: ["a", "b", "c"],
        items: [
          { id: "a", status: "active" },
          { id: "b", status: "active" },
          { id: "c", status: "active" },
        ],
        port,
      }),
    );
    assert.equal(summary.status, "partial");
    assert.equal(summary.acknowledged, 2);
    assert.equal(summary.failed, 1);
    assert.equal(summary.unconfirmed, 0);
    assert.equal(summary.unattempted, 0);
    assert.equal(summary.stopReason, null);
    assert.equal(summary.reconciled, "failed");
    assert.equal(summary.stale, false);
    assert.match(summary.message, /not confirmed; refresh the queue later/i);
    assert.ok(!summary.message.includes("reconciled with a fresh read"));
    assert.equal(calls.filter((call) => call.kind === "control").length, 3);
    assert.equal(calls.filter((call) => call.kind === "reconcile").length, 1);
  });

  it("connection epoch and client validation is mandatory and rejects before binding or IPC", async () => {
    const invalidConnections = [
      { epoch: -1, client: {} },
      { epoch: 1.5, client: {} },
      { epoch: Number.NaN, client: {} },
      { epoch: Number.MAX_SAFE_INTEGER + 1, client: {} },
      { epoch: "1", client: {} },
      { epoch: 1, client: null },
    ];
    for (const connection of invalidConnections) {
      const lock = makeGuard();
      const { port, calls } = makePort({});
      const summary = await runSelectedControl(
        request({ connection, port, guard: lock.guard }),
      );
      assert.equal(summary.status, "rejected");
      assert.equal(summary.stopReason, "invalidConnection");
      assert.equal(summary.dispatched, false);
      assert.equal(calls.filter((call) => call.kind === "bind").length, 0);
      assert.equal(calls.filter((call) => call.kind === "control").length, 0);
      assert.equal(lock.acquireCount(), 0);
    }
  });

  it("advisory isCurrent false or throwing is mandatory early-stop and marks stale with no dispatch", async () => {
    const client = {};
    const isCurrentHandlers = [
      () => false,
      () => undefined,
      () => {
        throw new Error("connection lost");
      },
    ];
    for (const isCurrent of isCurrentHandlers) {
      const { port, calls } = makePort({ isCurrent });
      const summary = await runSelectedControl(
        request({
          selectedIds: ["a", "b"],
          items: [
            { id: "a", status: "active" },
            { id: "b", status: "active" },
          ],
          connection: { epoch: 11, client },
          port,
        }),
      );
      assert.equal(summary.status, "stopped");
      assert.equal(summary.stopReason, "connectionChanged");
      assert.equal(summary.stale, true);
      assert.equal(summary.dispatched, false);
      assert.equal(summary.reconciled, "skipped");
      assert.equal(summary.connectionEpoch, 11);
      assert.equal(summary.results[0].status, "unattempted");
      assert.equal(summary.results[1].status, "unattempted");
      assert.equal(calls.filter((call) => call.kind === "control").length, 0);
      assert.equal(calls.filter((call) => call.kind === "reconcile").length, 0);
      const bindCall = calls.find((call) => call.kind === "bind");
      const currentCall = calls.find((call) => call.kind === "isCurrent");
      assert.equal(bindCall.connection.epoch, 11);
      assert.equal(bindCall.connection.client, client);
      assert.equal(currentCall.connection, bindCall.connection);
      assert.equal(Object.isFrozen(bindCall.connection), true);
    }
  });

  // This exercises one dispatch timeout stopping the tail; it is not an
  // end-to-end upper bound on duration, because each item may still consume
  // up to controlTimeoutMs before the first timeout stops the run.
  it(
    "maximum-sized selection: one dispatch timeout stops every remaining item (single-timeout stop, not an end-to-end duration bound)",
    { timeout: 5000 },
    async (t) => {
      t.mock.timers.enable({ apis: ["setTimeout"] });
      t.after(() => {
        t.mock.timers.reset();
      });
      const controlGate = deferred();
      const selectedIds = Array.from(
        { length: MAX_SELECTED_CONTROL_ITEMS },
        (_value, index) => `id-${index}`,
      );
      const { port, calls } = makePort({
        control() {
          return controlGate.promise;
        },
      });
      const pending = runSelectedControl(
        request({
          selectedIds,
          items: selectedIds.map((id) => ({ id, status: "active" })),
          port,
          controlTimeoutMs: 10,
        }),
      );
      pending.catch(() => {});
      let summary = null;
      try {
        await flushAsync();
        assert.equal(calls.filter((call) => call.kind === "control").length, 1);
        t.mock.timers.tick(10);
        await flushAsync();
      } finally {
        controlGate.resolve({ acknowledged: true, action: "pause", id: "id-0" });
      }
      summary = await withRealWatchdog(pending, "max-selection summary");
      await flushAsync();
      assert.equal(summary.total, MAX_SELECTED_CONTROL_ITEMS);
      assert.equal(summary.status, "unconfirmed");
      assert.equal(summary.stopReason, "timeout");
      assert.equal(summary.unconfirmed, 1);
      assert.equal(summary.unattempted, MAX_SELECTED_CONTROL_ITEMS - 1);
      assert.equal(summary.results.length, MAX_SELECTED_CONTROL_ITEMS);
      assert.equal(summary.results[0].code, "timeout");
      assert.ok(summary.results.slice(1).every((result) => result.status === "unattempted"));
      assert.equal(calls.filter((call) => call.kind === "control").length, 1);
      assert.equal(calls.filter((call) => call.kind === "reconcile").length, 1);
    },
  );
});

function makeAbortSignal() {
  let aborted = false;
  let addCount = 0;
  let removeCount = 0;
  const listeners = new Set();
  return {
    get aborted() {
      return aborted;
    },
    get addCount() {
      return addCount;
    },
    get removeCount() {
      return removeCount;
    },
    addEventListener(type, listener) {
      if (type !== "abort") return;
      addCount += 1;
      listeners.add(listener);
    },
    removeEventListener(type, listener) {
      if (type !== "abort") return;
      removeCount += 1;
      listeners.delete(listener);
    },
    abort() {
      if (aborted) return;
      aborted = true;
      for (const listener of [...listeners]) listener();
    },
    listenerCount() {
      return listeners.size;
    },
  };
}
