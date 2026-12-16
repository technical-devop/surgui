// @ts-nocheck — exercised at runtime by node --test (type stripping).
// Selected-item control orchestration tests. Fake port only; no daemon/UI.
import { describe, it } from "node:test";
import assert from "node:assert/strict";
import {
  MAX_SELECTED_CONTROL_BINDING_TOKEN_LENGTH,
  MAX_SELECTED_CONTROL_ID_LENGTH,
  MAX_SELECTED_CONTROL_ITEMS,
  SelectedControlPortFailure,
  runSelectedControl,
  selectedControlPortFailure,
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
        if (id === "b") throw selectedControlPortFailure("rejected");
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
        throw selectedControlPortFailure("notConnected");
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
        if (id === "b") throw selectedControlPortFailure("rejected");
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
        throw selectedControlPortFailure("superseded");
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
          lock.isHeld(),
          true,
          "PROPOSED safety requirement: the shared fence must stay poisoned/held while the timed-out control is unresolved, even after an early fresh reconcile",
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
          lock.isHeld(),
          true,
          "PROPOSED safety requirement: the shared fence must stay poisoned/held while the timed-out reconcile is unresolved",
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

  it(
    "PROPOSED safety requirement (not current contract): ambiguous control settlement before or after timeout keeps the fence poisoned with no overlap",
    { timeout: 5000 },
    async (t) => {
      t.mock.timers.enable({ apis: ["setTimeout"] });
      t.after(() => {
        t.mock.timers.reset();
      });
      // Ordering coverage for the summary race: whether the ambiguous raw
      // settlement wins before the control timer fires, or the bounded
      // timeout summary returns while the original promise is still pending,
      // the shared fence must remain poisoned/held and no overlapping
      // mutation or reconcile may be dispatched. Raw recovery/fencing tokens
      // on either the lease or the rejection error are not release proof.
      const lockVariants = [
        { name: "plain guard", tokens: null },
        {
          name: "recovery-token guard",
          tokens: { recoveryToken: "caller-asserted-recovery" },
        },
        {
          name: "fencing-token guard",
          tokens: { fencingToken: "caller-asserted-fence" },
        },
      ];
      const orderingVariants = [
        "ambiguous-settlement-before-timeout-wins-race",
        "timeout-summary-before-ambiguous-settlement",
      ];

      for (const ordering of orderingVariants) {
        for (const variant of lockVariants) {
          let held = false;
          let acquireCount = 0;
          let releaseCount = 0;
          const guard = {
            acquire() {
              if (held) throw new Error("busy");
              held = true;
              acquireCount += 1;
              const release = () => {
                if (!held) return;
                held = false;
                releaseCount += 1;
              };
              return variant.tokens === null
                ? release
                : { ...variant.tokens, release };
            },
          };
          const lock = {
            guard,
            isHeld: () => held,
            acquireCount: () => acquireCount,
            releaseCount: () => releaseCount,
          };
          const settlementBeforeTimeout =
            ordering === "ambiguous-settlement-before-timeout-wins-race";
          const gate = deferred();
          let controlSettled = false;
          const firstPort = makePort({
            control() {
              return gate.promise.finally(() => {
                controlSettled = true;
              });
            },
            reconcile() {
              return Promise.resolve({ fresh: true });
            },
          });
          const firstPending = runSelectedControl(
            request({
              selectedIds: ["a", "b"],
              items: [
                { id: "a", status: "active" },
                { id: "b", status: "active" },
                { id: "c", status: "active" },
              ],
              port: firstPort.port,
              guard: lock.guard,
              controlTimeoutMs: 10,
            }),
          );
          firstPending.catch(() => {});
          let firstSummary = null;

          const assertSecondBlocked = async (label) => {
            const secondPort = makePort({});
            const secondSummary = await withRealWatchdog(
              runSelectedControl(
                request({
                  selectedIds: ["c"],
                  items: [{ id: "c", status: "active" }],
                  port: secondPort.port,
                  guard: lock.guard,
                }),
              ),
              `${ordering} ${label} second mutation`,
            );
            assert.equal(
              secondSummary.status,
              "rejected",
              `${variant.name}: ${ordering}: ${label}: second mutation must be blocked`,
            );
            assert.equal(
              secondSummary.stopReason,
              "operationLockUnavailable",
              `${variant.name}: ${ordering}: ${label}`,
            );
            assert.equal(
              secondSummary.dispatched,
              false,
              `${variant.name}: ${ordering}: ${label}: second mutation must not dispatch`,
            );
            assert.equal(
              secondSummary.acknowledged,
              0,
              `${variant.name}: ${ordering}: ${label}`,
            );
            assert.equal(
              secondPort.calls.filter((call) => call.kind === "control").length,
              0,
              `${variant.name}: ${ordering}: ${label}: no overlapping control`,
            );
            assert.equal(
              secondPort.calls.filter((call) => call.kind === "reconcile").length,
              0,
              `${variant.name}: ${ordering}: ${label}: no overlapping reconcile`,
            );
            assert.equal(lock.acquireCount(), 1, `${variant.name}: ${ordering}: ${label}`);
            assert.equal(lock.isHeld(), true, `${variant.name}: ${ordering}: ${label}: fence must stay held`);
            assert.equal(lock.releaseCount(), 0, `${variant.name}: ${ordering}: ${label}`);
          };

          try {
            await flushAsync();
            assert.equal(
              firstPort.calls.filter((call) => call.kind === "control").length,
              1,
              `${variant.name}: ${ordering}: first control dispatched once`,
            );
            assert.equal(controlSettled, false, `${variant.name}: ${ordering}`);

            if (settlementBeforeTimeout) {
              gate.reject(
                Object.assign(new Error("raw ambiguous control failure"), {
                  recoveryToken: "caller-asserted-recovery",
                  fencingToken: "caller-asserted-fence",
                }),
              );
            } else {
              t.mock.timers.tick(10);
              await flushAsync();
              assert.equal(
                controlSettled,
                false,
                `${variant.name}: ${ordering}: timeout summary must not settle the underlying control`,
              );
            }

            firstSummary = await withRealWatchdog(
              firstPending,
              `${variant.name}: ${ordering}: first summary`,
            );
            assert.equal(firstSummary.status, "unconfirmed", `${variant.name}: ${ordering}`);
            assert.equal(firstSummary.acknowledged, 0, `${variant.name}: ${ordering}`);
            assert.equal(firstSummary.unconfirmed, 1, `${variant.name}: ${ordering}`);
            assert.equal(firstSummary.unattempted, 1, `${variant.name}: ${ordering}`);
            assert.equal(firstSummary.results[0].status, "unconfirmed", `${variant.name}: ${ordering}`);
            assert.equal(
              firstSummary.results[0].code,
              settlementBeforeTimeout ? "ambiguous" : "timeout",
              `${variant.name}: ${ordering}: settlement ordering must choose the expected summary code`,
            );
            assert.equal(
              firstSummary.stopReason,
              settlementBeforeTimeout ? "unconfirmed" : "timeout",
              `${variant.name}: ${ordering}: settlement ordering must choose the expected stop reason`,
            );
            assert.equal(firstSummary.reconciled, "done", `${variant.name}: ${ordering}`);
            assert.equal(
              controlSettled,
              settlementBeforeTimeout,
              `${variant.name}: ${ordering}: only the pre-timeout ordering settles the original control`,
            );
            assert.equal(lock.acquireCount(), 1, `${variant.name}: ${ordering}`);
            assert.equal(lock.isHeld(), true, `${variant.name}: ${ordering}: fence poisoned after first summary`);
            assert.equal(lock.releaseCount(), 0, `${variant.name}: ${ordering}`);

            if (settlementBeforeTimeout) {
              await assertSecondBlocked("after ambiguous settlement");
            } else {
              await assertSecondBlocked("while original control pending");
              gate.reject(
                Object.assign(new Error("raw ambiguous late control failure"), {
                  recoveryToken: "caller-asserted-recovery",
                  fencingToken: "caller-asserted-fence",
                }),
              );
              await flushAsync();
              assert.equal(controlSettled, true, `${variant.name}: ${ordering}: late rejection settles original control`);
              assert.equal(
                lock.isHeld(),
                true,
                `${variant.name}: ${ordering}: late raw rejection and token strings must not release the poisoned fence`,
              );
              assert.equal(lock.releaseCount(), 0, `${variant.name}: ${ordering}`);
              await assertSecondBlocked("after late ambiguous settlement");
            }

            assert.equal(lock.isHeld(), true, `${variant.name}: ${ordering}: fence stays held fail closed`);
            assert.equal(lock.releaseCount(), 0, `${variant.name}: ${ordering}`);
            assert.equal(
              firstPort.calls.filter((call) => call.kind === "control").length,
              1,
              `${variant.name}: ${ordering}: timed-out/original control is never retried`,
            );
            assert.equal(
              firstPort.calls.filter((call) => call.kind === "reconcile").length,
              1,
              `${variant.name}: ${ordering}: no extra reconcile after late settlement`,
            );
          } finally {
            gate.reject(new Error("bounded test cleanup"));
            await flushAsync();
          }
        }
      }
    },
  );

  // Only the trusted SelectedControlPortFailure class is a typed rejection
  // discriminant. Exact/arbitrary strings, Error instances and plain objects
  // with plausible fields must remain ambiguous.
  const arbitraryErrorVariants = [
    {
      name: "string text mentioning notconnected",
      makeError: () => "upstream wrapper reported notconnected",
    },
    {
      name: "exact known string notconnected",
      makeError: () => "notconnected",
    },
    {
      name: "exact known string unauthorized",
      makeError: () => "unauthorized",
    },
    {
      name: "Error text mentioning unauthorized",
      makeError: () => new Error("proxy said unauthorized while reading the response"),
    },
    {
      name: "plain object with code unauthorized",
      makeError: () => ({ code: "unauthorized" }),
    },
    {
      name: "plain object with notConnected stage",
      makeError: () => ({ stage: "notConnected" }),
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

  it("trusted typed port rejections map known stages and typed timeout stays unconfirmed", async () => {
    const typedTimeout = await runSelectedControl(
      request({
        selectedIds: ["a", "b"],
        items: [
          { id: "a", status: "active" },
          { id: "b", status: "active" },
        ],
        port: makePort({
          async control() {
            throw new SelectedControlPortFailure("timeout");
          },
        }).port,
      }),
    );
    assert.equal(typedTimeout.status, "unconfirmed");
    assert.equal(typedTimeout.results[0].status, "unconfirmed");
    assert.equal(typedTimeout.results[0].code, "timeout");
    assert.equal(typedTimeout.stopReason, "timeout");
    assert.equal(typedTimeout.results[1].status, "unattempted");

    const typedAmbiguous = await runSelectedControl(
      request({
        selectedIds: ["a"],
        items: [{ id: "a", status: "active" }],
        port: makePort({
          async control() {
            throw new SelectedControlPortFailure("ambiguous");
          },
        }).port,
      }),
    );
    assert.equal(typedAmbiguous.status, "unconfirmed");
    assert.equal(typedAmbiguous.results[0].code, "ambiguous");
  });

  it("partial results with a failed reconcile emit the refresh-later warning", async () => {
    const { port, calls } = makePort({
      async control(_connection, action, id) {
        if (id === "b") throw selectedControlPortFailure("rejected");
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

  it("ambiguous late control settlement keeps a plain guard and any token-bearing lease poisoned fail-closed", async () => {
    const plainLock = makeGuard();
    const firstGate = deferred();
    const firstPort = makePort({
      control() {
        return firstGate.promise;
      },
    });
    const firstSummary = await withRealWatchdog(
      runSelectedControl(
        request({
          selectedIds: ["a"],
          items: [{ id: "a", status: "active" }],
          port: firstPort.port,
          guard: plainLock.guard,
          controlTimeoutMs: 5,
        }),
      ),
      "plain guard timeout summary",
    );
    assert.equal(firstSummary.status, "unconfirmed");
    assert.equal(plainLock.isHeld(), true);
    firstGate.reject("ambiguous late failure");
    await flushAsync();
    assert.equal(plainLock.isHeld(), true);
    assert.equal(plainLock.releaseCount(), 0);

    const tokenVariants = [
      { recoveryToken: "caller-asserted-recovery" },
      { fencingToken: "caller-asserted-fence" },
      {
        recoveryToken: "caller-asserted-recovery",
        fencingToken: "caller-asserted-fence",
      },
    ];
    for (const tokens of tokenVariants) {
      let leaseHeld = false;
      let leaseReleaseCount = 0;
      const tokenGuard = {
        acquire() {
          if (leaseHeld) throw new Error("busy");
          leaseHeld = true;
          return {
            ...tokens,
            release() {
              if (!leaseHeld) return;
              leaseHeld = false;
              leaseReleaseCount += 1;
            },
          };
        },
      };
      const gate = deferred();
      const { port } = makePort({
        control() {
          return gate.promise;
        },
      });
      const summary = await withRealWatchdog(
        runSelectedControl(
          request({
            selectedIds: ["a"],
            items: [{ id: "a", status: "active" }],
            port,
            guard: tokenGuard,
            controlTimeoutMs: 5,
          }),
        ),
        "token-bearing guard timeout summary",
      );
      assert.equal(summary.status, "unconfirmed");
      assert.equal(leaseHeld, true);
      gate.reject("ambiguous late failure");
      await flushAsync();
      assert.equal(
        leaseHeld,
        true,
        "raw recoveryToken/fencingToken strings are not a backend fence",
      );
      assert.equal(
        leaseReleaseCount,
        0,
        "a poisoned token-bearing lease must stay held fail closed",
      );
    }
  });

  it("total deadline bounds dispatch and skips reconciliation when it expires", async () => {
    const gate = deferred();
    const { port, calls } = makePort({
      control() {
        return gate.promise;
      },
    });
    const summary = await withRealWatchdog(
      runSelectedControl(
        request({
          selectedIds: ["a", "b", "c"],
          items: [
            { id: "a", status: "active" },
            { id: "b", status: "active" },
            { id: "c", status: "active" },
          ],
          port,
          controlTimeoutMs: 1000,
          totalTimeoutMs: 5,
        }),
      ),
      "total deadline summary",
    );
    assert.equal(summary.status, "unconfirmed");
    assert.equal(summary.stopReason, "timeout");
    assert.equal(summary.results[0].code, "timeout");
    assert.equal(summary.results[1].status, "unattempted");
    assert.equal(summary.results[2].status, "unattempted");
    assert.equal(calls.filter((call) => call.kind === "control").length, 1);
    assert.equal(calls.filter((call) => call.kind === "reconcile").length, 0);
    gate.resolve({ acknowledged: true, action: "pause", id: "a" });
    await flushAsync();
  });

  it("monotonic total deadline stops immediate-settlement dispatches between items", async () => {
    let now = 0;
    const { port, calls } = makePort({
      control(_connection, action, id) {
        now += 4;
        return Promise.resolve({ acknowledged: true, action, id });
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
        controlTimeoutMs: 1000,
        totalTimeoutMs: 5,
        monotonicNow: () => now,
      }),
    );

    assert.deepEqual(
      calls.filter((call) => call.kind === "control").map((call) => call.id),
      ["a", "b"],
      "elapsed monotonic deadline must stop the next dispatch even with immediate settlements",
    );
    assert.equal(calls.filter((call) => call.kind === "reconcile").length, 0);
    assert.equal(summary.stopReason, "timeout");
    assert.equal(summary.results[2].status, "unattempted");
    assert.equal(summary.results[2].code, "timeout");
    assert.equal(summary.reconciled, "failed");
    assert.match(summary.message, /refresh the queue later/i);
  });

  it("monotonic total deadline is checked before reconcile after immediate settlements", async () => {
    let now = 0;
    const { port, calls } = makePort({
      control(_connection, action, id) {
        now += 5;
        return Promise.resolve({ acknowledged: true, action, id });
      },
    });
    const summary = await runSelectedControl(
      request({
        selectedIds: ["a"],
        items: [{ id: "a", status: "active" }],
        port,
        totalTimeoutMs: 5,
        monotonicNow: () => now,
      }),
    );

    assert.equal(calls.filter((call) => call.kind === "control").length, 1);
    assert.equal(
      calls.filter((call) => call.kind === "reconcile").length,
      0,
      "the elapsed monotonic deadline must skip reconciliation",
    );
    assert.equal(summary.stopReason, "timeout");
    assert.equal(summary.reconciled, "failed");
    assert.match(summary.message, /refresh the queue later/i);
  });

  it("total deadline expiring during advisory isCurrent prevents dispatch and does not poison the guard", async () => {
    let now = 0;
    const lock = makeGuard();
    const { port, calls } = makePort({
      isCurrent() {
        now = 10;
        return true;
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
        guard: lock.guard,
        totalTimeoutMs: 5,
        monotonicNow: () => now,
      }),
    );

    assert.equal(calls.filter((call) => call.kind === "control").length, 0);
    assert.equal(calls.filter((call) => call.kind === "reconcile").length, 0);
    assert.equal(summary.dispatched, false);
    assert.equal(summary.stopReason, "timeout");
    assert.equal(summary.status, "stopped");
    assert.equal(summary.acknowledged, 0);
    assert.equal(summary.unconfirmed, 0);
    assert.equal(summary.unattempted, 2);
    assert.equal(summary.results[0].status, "unattempted");
    assert.equal(summary.results[0].code, "timeout");
    assert.equal(summary.results[1].status, "unattempted");
    assert.equal(summary.reconciled, "skipped");
    assert.equal(lock.acquireCount(), 1);
    assert.equal(lock.releaseCount(), 1);
    assert.equal(lock.isHeld(), false);
  });

  it("total deadline expiring while the dispatch microtask is queued prevents port.control and does not poison", async () => {
    let now = 0;
    const lock = makeGuard();
    const { port, calls } = makePort({
      isCurrent() {
        Promise.resolve().then(() => {
          now = 10;
        });
        return true;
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
        guard: lock.guard,
        totalTimeoutMs: 5,
        monotonicNow: () => now,
      }),
    );

    assert.equal(calls.filter((call) => call.kind === "control").length, 0);
    assert.equal(calls.filter((call) => call.kind === "reconcile").length, 0);
    assert.equal(summary.dispatched, false);
    assert.equal(summary.stopReason, "timeout");
    assert.equal(summary.unattempted, 2);
    assert.equal(summary.unconfirmed, 0);
    assert.equal(summary.results[0].status, "unattempted");
    assert.equal(summary.results[0].code, "timeout");
    assert.equal(summary.results[1].status, "unattempted");
    assert.equal(summary.reconciled, "skipped");
    assert.equal(lock.acquireCount(), 1);
    assert.equal(lock.releaseCount(), 1);
    assert.equal(lock.isHeld(), false);
  });

  it("total deadline expiring during pre-reconcile isCurrent prevents port.reconcile", async () => {
    let now = 0;
    let isCurrentCalls = 0;
    const lock = makeGuard();
    const { port, calls } = makePort({
      isCurrent() {
        isCurrentCalls += 1;
        if (isCurrentCalls === 3) now = 10;
        return true;
      },
    });
    const summary = await runSelectedControl(
      request({
        selectedIds: ["a"],
        items: [{ id: "a", status: "active" }],
        port,
        guard: lock.guard,
        totalTimeoutMs: 5,
        monotonicNow: () => now,
      }),
    );

    assert.equal(calls.filter((call) => call.kind === "control").length, 1);
    assert.equal(
      calls.filter((call) => call.kind === "reconcile").length,
      0,
      "deadline expiring during the pre-reconcile isCurrent check must skip port.reconcile",
    );
    assert.equal(isCurrentCalls, 3);
    assert.equal(summary.acknowledged, 1);
    assert.equal(summary.stopReason, "timeout");
    assert.equal(summary.reconciled, "failed");
    assert.match(summary.message, /refresh the queue later/i);
    assert.equal(lock.acquireCount(), 1);
    assert.equal(lock.releaseCount(), 1);
    assert.equal(lock.isHeld(), false);
  });

  it("total deadline expiring while the reconcile microtask is queued prevents port.reconcile", async () => {
    let now = 0;
    let isCurrentCalls = 0;
    const lock = makeGuard();
    const { port, calls } = makePort({
      isCurrent() {
        isCurrentCalls += 1;
        if (isCurrentCalls === 3) {
          Promise.resolve().then(() => {
            now = 10;
          });
        }
        return true;
      },
    });
    const summary = await runSelectedControl(
      request({
        selectedIds: ["a"],
        items: [{ id: "a", status: "active" }],
        port,
        guard: lock.guard,
        totalTimeoutMs: 5,
        monotonicNow: () => now,
      }),
    );

    assert.equal(calls.filter((call) => call.kind === "control").length, 1);
    assert.equal(
      calls.filter((call) => call.kind === "reconcile").length,
      0,
      "deadline expiring before the queued reconcile microtask runs must skip port.reconcile",
    );
    assert.equal(isCurrentCalls, 3);
    assert.equal(summary.acknowledged, 1);
    assert.equal(summary.stopReason, "timeout");
    assert.equal(summary.reconciled, "failed");
    assert.match(summary.message, /refresh the queue later/i);
    assert.equal(lock.acquireCount(), 1);
    assert.equal(lock.releaseCount(), 1);
    assert.equal(lock.isHeld(), false);
  });

  it("invalid, throwing, or backwards monotonic clock fails closed before dispatch and safely releases guard and listener", async () => {
    const epochBase = 1_700_000_000_000;
    const variants = [
      {
        name: "throw",
        next: () => {
          throw new Error("clock exploded");
        },
      },
      { name: "NaN", next: () => Number.NaN },
      { name: "backwards", next: () => epochBase - 1 },
    ];
    for (const variant of variants) {
      let reads = 0;
      const lock = makeGuard();
      const signal = makeAbortSignal();
      const { port, calls } = makePort({});
      const summary = await runSelectedControl(
        request({
          selectedIds: ["a", "b"],
          items: [
            { id: "a", status: "active" },
            { id: "b", status: "active" },
          ],
          port,
          guard: lock.guard,
          signal,
          totalTimeoutMs: 100,
          monotonicNow: () => {
            reads += 1;
            if (reads === 1) return epochBase;
            return variant.next();
          },
        }),
      );

      assert.equal(
        calls.filter((call) => call.kind === "control").length,
        0,
        variant.name,
      );
      assert.equal(
        calls.filter((call) => call.kind === "reconcile").length,
        0,
        variant.name,
      );
      assert.equal(summary.dispatched, false, variant.name);
      assert.equal(summary.stopReason, "timeout", variant.name);
      assert.equal(summary.results[0].status, "unattempted", variant.name);
      assert.equal(summary.results[0].code, "timeout", variant.name);
      assert.equal(summary.results[1].status, "unattempted", variant.name);
      assert.equal(lock.acquireCount(), 1, variant.name);
      assert.equal(lock.releaseCount(), 1, variant.name);
      assert.equal(lock.isHeld(), false, variant.name);
      assert.equal(signal.listenerCount(), 0, variant.name);
    }
  });

  it("monotonic clock throw/NaN/backwards after a prior dispatched control stops further dispatch and poisons the guard", async () => {
    const epochBase = 1_700_000_000_000;
    const variants = [
      {
        name: "throw",
        next: () => {
          throw new Error("clock exploded");
        },
      },
      { name: "NaN", next: () => Number.NaN },
      { name: "backwards", next: () => epochBase - 1 },
    ];
    for (const variant of variants) {
      let reads = 0;
      const lock = makeGuard();
      const { port, calls } = makePort({
        control(_connection, action, id) {
          return Promise.resolve({ acknowledged: true, action, id });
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
          guard: lock.guard,
          totalTimeoutMs: 100,
          monotonicNow: () => {
            reads += 1;
            if (reads <= 3) return epochBase;
            return variant.next();
          },
        }),
      );

      assert.deepEqual(
        calls.filter((call) => call.kind === "control").map((call) => call.id),
        ["a"],
        variant.name,
      );
      assert.equal(
        calls.filter((call) => call.kind === "reconcile").length,
        0,
        variant.name,
      );
      assert.equal(summary.results[0].status, "acknowledged", variant.name);
      assert.equal(summary.results[1].status, "unattempted", variant.name);
      assert.equal(summary.results[2].status, "unattempted", variant.name);
      assert.equal(summary.stopReason, "timeout", variant.name);
      assert.equal(summary.reconciled, "failed", variant.name);
      assert.equal(lock.isHeld(), true, variant.name);
      assert.equal(lock.releaseCount(), 0, variant.name);
    }
  });

  it("guard and abort listener cleanup run even when the initial monotonic clock read fails", async () => {
    const lock = makeGuard();
    const signal = makeAbortSignal();
    const { port, calls } = makePort({});
    const summary = await runSelectedControl(
      request({
        selectedIds: ["a"],
        items: [{ id: "a", status: "active" }],
        port,
        guard: lock.guard,
        signal,
        monotonicNow: () => {
          throw new Error("initial clock failed");
        },
      }),
    );

    assert.equal(calls.filter((call) => call.kind === "control").length, 0);
    assert.equal(summary.stopReason, "timeout");
    assert.equal(summary.results[0].status, "unattempted");
    assert.equal(lock.acquireCount(), 1);
    assert.equal(lock.releaseCount(), 1);
    assert.equal(lock.isHeld(), false);
    assert.equal(signal.addCount, 1);
    assert.equal(signal.removeCount, 1);
    assert.equal(signal.listenerCount(), 0);
  });

  it("throwing platform performance clock fails closed without fallback and still cleans up", async () => {
    if (
      typeof performance === "undefined" ||
      typeof performance.now !== "function"
    ) {
      return;
    }
    const originalNow = performance.now;
    let reads = 0;
    let patched = false;
    const throwingNow = () => {
      reads += 1;
      throw new Error("platform clock exploded");
    };
    try {
      try {
        Object.defineProperty(performance, "now", {
          configurable: true,
          value: throwingNow,
        });
        patched = performance.now === throwingNow;
      } catch {
        try {
          performance.now = throwingNow;
          patched = performance.now === throwingNow;
        } catch {
          patched = false;
        }
      }
      if (!patched) return;
      const lock = makeGuard();
      const signal = makeAbortSignal();
      const { port, calls } = makePort({});
      const summary = await runSelectedControl(
        request({
          selectedIds: ["a", "b"],
          items: [
            { id: "a", status: "active" },
            { id: "b", status: "active" },
          ],
          port,
          guard: lock.guard,
          signal,
          totalTimeoutMs: 100,
        }),
      );

      assert.ok(reads >= 1, "platform clock must be sampled");
      assert.equal(calls.filter((call) => call.kind === "control").length, 0);
      assert.equal(calls.filter((call) => call.kind === "reconcile").length, 0);
      assert.equal(summary.dispatched, false);
      assert.equal(summary.stopReason, "timeout");
      assert.equal(summary.results[0].status, "unattempted");
      assert.equal(summary.results[1].status, "unattempted");
      assert.equal(lock.acquireCount(), 1);
      assert.equal(lock.releaseCount(), 1);
      assert.equal(lock.isHeld(), false);
      assert.equal(signal.listenerCount(), 0);
    } finally {
      try {
        Object.defineProperty(performance, "now", {
          configurable: true,
          writable: true,
          value: originalNow,
        });
      } catch {
        try {
          performance.now = originalNow;
        } catch {}
      }
    }
  });

  it("throwing global performance accessor and absent platform source fail closed before dispatch with cleanup", async () => {
    const variants = [
      {
        name: "throwing global performance accessor",
        install() {
          Object.defineProperty(globalThis, "performance", {
            configurable: true,
            get() {
              throw new Error("global performance exploded");
            },
          });
        },
      },
      {
        name: "absent platform source",
        install() {
          Object.defineProperty(globalThis, "performance", {
            configurable: true,
            writable: true,
            value: undefined,
          });
        },
      },
    ];
    for (const variant of variants) {
      const descriptor = Object.getOwnPropertyDescriptor(globalThis, "performance");
      try {
        variant.install();
        const lock = makeGuard();
        const signal = makeAbortSignal();
        const { port, calls } = makePort({});
        const summary = await withRealWatchdog(
          runSelectedControl(
            request({
              selectedIds: ["a", "b"],
              items: [
                { id: "a", status: "active" },
                { id: "b", status: "active" },
              ],
              port,
              guard: lock.guard,
              signal,
              totalTimeoutMs: 100,
            }),
          ),
          `fail-closed monotonic source ${variant.name}`,
        );
        assert.equal(calls.filter((c) => c.kind === "control").length, 0, variant.name);
        assert.equal(calls.filter((c) => c.kind === "reconcile").length, 0, variant.name);
        assert.equal(summary.dispatched, false, variant.name);
        assert.equal(summary.total, 2, variant.name);
        assert.equal(summary.results.length, 2, variant.name);
        assert.equal(summary.acknowledged, 0, variant.name);
        assert.equal(summary.unconfirmed, 0, variant.name);
        assert.equal(summary.unattempted, 2, variant.name);
        assert.equal(summary.stopReason, "timeout", variant.name);
        assert.equal(summary.status, "stopped", variant.name);
        assert.equal(summary.reconciled, "skipped", variant.name);
        assert.equal(summary.results[0].status, "unattempted", variant.name);
        assert.equal(summary.results[0].code, "timeout", variant.name);
        assert.equal(summary.results[1].status, "unattempted", variant.name);
        assert.equal(summary.results[1].code, "timeout", variant.name);
        assert.equal(lock.acquireCount(), 1, variant.name);
        assert.equal(lock.releaseCount(), 1, variant.name);
        assert.equal(lock.isHeld(), false, variant.name);
        assert.equal(signal.listenerCount(), 0, variant.name);
        assert.equal(signal.addCount, 1, variant.name);
        assert.equal(signal.removeCount, 1, variant.name);
      } finally {
        try {
          if (descriptor === undefined) {
            delete globalThis["performance"];
          } else {
            Object.defineProperty(globalThis, "performance", descriptor);
          }
        } catch {}
      }
    }
  });

  it("abort triggered synchronously during advisory isCurrent prevents dispatch with no side effect", async () => {
    const signal = makeAbortSignal();
    const lock = makeGuard();
    let isCurrentCalls = 0;
    const { port, calls } = makePort({
      isCurrent() {
        isCurrentCalls += 1;
        if (isCurrentCalls === 1) signal.abort();
        return true;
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
        guard: lock.guard,
        signal,
      }),
    );

    assert.equal(calls.filter((call) => call.kind === "control").length, 0);
    assert.equal(calls.filter((call) => call.kind === "reconcile").length, 0);
    assert.equal(summary.dispatched, false);
    assert.equal(summary.status, "stopped");
    assert.equal(summary.stopReason, "aborted");
    assert.equal(summary.results[0].status, "unattempted");
    assert.equal(summary.results[0].code, "aborted");
    assert.equal(summary.results[1].status, "unattempted");
    assert.equal(summary.results[1].code, "aborted");
    assert.equal(lock.acquireCount(), 1);
    assert.equal(lock.releaseCount(), 1);
    assert.equal(lock.isHeld(), false);
    assert.equal(signal.listenerCount(), 0);
  });

  it("abort queued before the scheduled control microtask prevents dispatch with no side effect", async () => {
    const signal = makeAbortSignal();
    const lock = makeGuard();
    let isCurrentCalls = 0;
    const { port, calls } = makePort({
      isCurrent() {
        isCurrentCalls += 1;
        if (isCurrentCalls === 1) {
          Promise.resolve().then(() => signal.abort());
        }
        return true;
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
        guard: lock.guard,
        signal,
      }),
    );

    assert.equal(calls.filter((call) => call.kind === "control").length, 0);
    assert.equal(calls.filter((call) => call.kind === "reconcile").length, 0);
    assert.equal(summary.dispatched, false);
    assert.equal(summary.status, "stopped");
    assert.equal(summary.stopReason, "aborted");
    assert.equal(summary.results[0].status, "unattempted");
    assert.equal(summary.results[0].code, "aborted");
    assert.equal(summary.results[1].status, "unattempted");
    assert.equal(summary.results[1].code, "aborted");
    assert.equal(lock.acquireCount(), 1);
    assert.equal(lock.releaseCount(), 1);
    assert.equal(lock.isHeld(), false);
    assert.equal(signal.listenerCount(), 0);
  });

  it("trusted failure stage getter is parsed once so an alternating stage cannot dispatch later items and poisons the guard", async () => {
    let stageReads = 0;
    const stageError = new SelectedControlPortFailure("rejected");
    Object.defineProperty(stageError, "stage", {
      configurable: true,
      get() {
        stageReads += 1;
        return stageReads === 1 ? "ambiguous" : "rejected";
      },
    });
    const lock = makeGuard();
    const { port, calls } = makePort({
      async control() {
        throw stageError;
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
        guard: lock.guard,
      }),
    );

    assert.equal(stageReads, 1, "the failure stage getter must be read exactly once");
    assert.deepEqual(
      calls.filter((call) => call.kind === "control").map((call) => call.id),
      ["a"],
      "an alternating stage getter must not let the tail dispatch",
    );
    assert.equal(summary.status, "unconfirmed");
    assert.equal(summary.stopReason, "unconfirmed");
    assert.equal(summary.acknowledged, 0);
    assert.equal(summary.unconfirmed, 1);
    assert.equal(summary.unattempted, 1);
    assert.equal(summary.results[0].status, "unconfirmed");
    assert.equal(summary.results[0].code, "ambiguous");
    assert.equal(summary.results[1].status, "unattempted");
    assert.equal(lock.isHeld(), true, "an ambiguous settlement must keep the fence poisoned and held");
    assert.equal(lock.releaseCount(), 0);
  });

  it("acknowledgement getter is parsed once and the same record controls guard safety and reporting", async () => {
    let acknowledgedReads = 0;
    const ack = { action: "pause", id: "a" };
    Object.defineProperty(ack, "acknowledged", {
      enumerable: true,
      get() {
        acknowledgedReads += 1;
        return acknowledgedReads > 1;
      },
    });
    const lock = makeGuard();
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
        guard: lock.guard,
      }),
    );

    assert.equal(acknowledgedReads, 1, "the ACK getter must be read exactly once");
    assert.deepEqual(
      calls.filter((call) => call.kind === "control").map((call) => call.id),
      ["a"],
      "an alternating ACK getter must not dispatch the tail",
    );
    assert.equal(summary.status, "unconfirmed");
    assert.equal(summary.stopReason, "unconfirmed");
    assert.equal(summary.acknowledged, 0);
    assert.equal(summary.unconfirmed, 1);
    assert.equal(summary.unattempted, 1);
    assert.equal(summary.results[0].status, "unconfirmed");
    assert.equal(summary.results[0].code, "missingAcknowledgement");
    assert.equal(summary.results[1].status, "unattempted");
    assert.equal(lock.isHeld(), true, "an invalid ACK settlement must keep the fence poisoned and held");
    assert.equal(lock.releaseCount(), 0);
  });

  it("failed outcome after dispatched mutation and failed reconcile emits refresh warning", async () => {
    const { port, calls } = makePort({
      async control() {
        throw selectedControlPortFailure("rejected");
      },
      async reconcile() {
        throw new Error("no fresh read");
      },
    });
    const summary = await runSelectedControl(
      request({
        selectedIds: ["a"],
        items: [{ id: "a", status: "active" }],
        port,
      }),
    );
    assert.equal(summary.dispatched, true);
    assert.equal(summary.status, "failed");
    assert.equal(summary.reconciled, "failed");
    assert.equal(calls.filter((call) => call.kind === "control").length, 1);
    assert.equal(calls.filter((call) => call.kind === "reconcile").length, 1);
    assert.match(summary.message, /refresh the queue later/i);
    assert.ok(!summary.message.includes("reconciled with a fresh read"));
  });

  it("disconnected stop after dispatched mutation and failed reconcile emits refresh warning", async () => {
    const { port, calls } = makePort({
      async control() {
        throw selectedControlPortFailure("notConnected");
      },
      async reconcile() {
        throw new Error("no fresh read");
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
    assert.equal(summary.dispatched, true);
    assert.equal(summary.stopReason, "disconnected");
    assert.equal(summary.reconciled, "failed");
    assert.equal(summary.results[0].status, "failed");
    assert.equal(summary.results[1].status, "unattempted");
    assert.equal(calls.filter((call) => call.kind === "control").length, 1);
    assert.equal(calls.filter((call) => call.kind === "reconcile").length, 1);
    assert.match(summary.message, /refresh the queue later/i);
  });

  it("late invalid ACK after timeout poisons the guard and never releases", async () => {
    const hostileAck = {};
    Object.defineProperty(hostileAck, "acknowledged", {
      get() {
        throw new Error("late ack getter exploded");
      },
    });
    const lateInvalidAcks = [
      { acknowledged: true, action: "pause", id: "other" },
      { acknowledged: false, action: "pause", id: "a" },
      hostileAck,
    ];
    for (const lateAck of lateInvalidAcks) {
      const lock = makeGuard();
      const gate = deferred();
      const { port } = makePort({
        control() {
          return gate.promise;
        },
      });
      const summary = await withRealWatchdog(
        runSelectedControl(
          request({
            selectedIds: ["a"],
            items: [{ id: "a", status: "active" }],
            port,
            guard: lock.guard,
            controlTimeoutMs: 5,
          }),
        ),
        "late invalid ack timeout summary",
      );
      assert.equal(summary.status, "unconfirmed");
      assert.equal(summary.stopReason, "timeout");
      assert.equal(lock.isHeld(), true);
      gate.resolve(lateAck);
      await flushAsync();
      assert.equal(summary.acknowledged, 0);
      assert.equal(lock.isHeld(), true, "late invalid ACK must poison the guard");
      assert.equal(lock.releaseCount(), 0);
    }
  });

  it("synchronous adapter throws and raw rejections are ambiguous and poison the guard", async () => {
    const variants = [
      {
        name: "sync throw",
        install(port) {
          port.control = () => {
            throw new Error("sync adapter failure");
          };
        },
      },
      {
        name: "raw async rejection",
        install(port) {
          port.control = async () => {
            throw new Error("raw adapter failure");
          };
        },
      },
      {
        name: "raw string rejection",
        install(port) {
          port.control = async () => {
            throw "raw string failure";
          };
        },
      },
    ];
    for (const variant of variants) {
      const lock = makeGuard();
      const { port } = makePort({});
      variant.install(port);
      const summary = await withRealWatchdog(
        runSelectedControl(
          request({
            selectedIds: ["a"],
            items: [{ id: "a", status: "active" }],
            port,
            guard: lock.guard,
          }),
        ),
        `${variant.name} summary`,
      );
      assert.equal(summary.status, "unconfirmed", variant.name);
      assert.equal(summary.results[0].status, "unconfirmed", variant.name);
      assert.equal(summary.results[0].code, "ambiguous", variant.name);
      assert.ok(!summary.message.includes("adapter failure"), variant.name);
      assert.ok(!summary.message.includes("string failure"), variant.name);
      assert.equal(lock.isHeld(), true, `${variant.name} must poison the guard`);
      assert.equal(lock.releaseCount(), 0, variant.name);
    }
  });

  it("rejected reconcile is read-only and releases the guard exactly once after safe control settlement", async () => {
    const lock = makeGuard();
    const { port, calls } = makePort({
      control(_connection, action, id) {
        return Promise.resolve({ acknowledged: true, action, id });
      },
      reconcile() {
        return Promise.reject(new Error("joined existing refresh"));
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
        guard: lock.guard,
      }),
    );
    assert.equal(summary.status, "done");
    assert.equal(summary.acknowledged, 2);
    assert.equal(summary.reconciled, "failed");
    assert.match(summary.message, /refresh the queue later/i);
    assert.equal(lock.acquireCount(), 1);
    assert.equal(lock.releaseCount(), 1);
    assert.equal(lock.isHeld(), false);
    assert.equal(calls.filter((call) => call.kind === "control").length, 2);
    assert.equal(calls.filter((call) => call.kind === "reconcile").length, 1);
  });

  it("typed timeout and superseded control rejections poison the guard while definitive rejections release exactly once", async () => {
    for (const stage of ["timeout", "superseded"]) {
      const lock = makeGuard();
      const { port } = makePort({
        async control() {
          throw selectedControlPortFailure(stage);
        },
      });
      const summary = await runSelectedControl(
        request({
          selectedIds: ["a"],
          items: [{ id: "a", status: "active" }],
          port,
          guard: lock.guard,
        }),
      );
      assert.equal(summary.status, "unconfirmed", stage);
      assert.equal(summary.results[0].status, "unconfirmed", stage);
      assert.equal(
        summary.results[0].code,
        stage === "timeout" ? "timeout" : "connectionChanged",
        stage,
      );
      assert.equal(lock.isHeld(), true, `${stage} must poison the guard`);
      assert.equal(lock.releaseCount(), 0, stage);
    }

    for (const stage of ["rejected", "notConnected"]) {
      const lock = makeGuard();
      const { port } = makePort({
        async control() {
          throw selectedControlPortFailure(stage);
        },
      });
      const summary = await runSelectedControl(
        request({
          selectedIds: ["a"],
          items: [{ id: "a", status: "active" }],
          port,
          guard: lock.guard,
        }),
      );
      assert.equal(summary.results[0].status, "failed", stage);
      assert.equal(summary.results[0].code, stage, stage);
      assert.equal(lock.acquireCount(), 1, stage);
      assert.equal(lock.releaseCount(), 1, `${stage} definitive rejection releases once`);
      assert.equal(lock.isHeld(), false, stage);
    }
  });

  it("adversarial throwing getters in ACK and failure parsing stay bounded, ambiguous, and poison the guard", async () => {
    const ackLock = makeGuard();
    const hostileAck = {};
    Object.defineProperty(hostileAck, "acknowledged", {
      get() {
        throw new Error("ack getter exploded");
      },
    });
    const { port: ackPort } = makePort({
      control() {
        return Promise.resolve(hostileAck);
      },
    });
    const ackSummary = await withRealWatchdog(
      runSelectedControl(
        request({
          selectedIds: ["a"],
          items: [{ id: "a", status: "active" }],
          port: ackPort,
          guard: ackLock.guard,
        }),
      ),
      "throwing ACK getter summary",
    );
    assert.equal(ackSummary.status, "unconfirmed");
    assert.equal(ackSummary.results[0].status, "unconfirmed");
    assert.equal(ackSummary.results[0].code, "missingAcknowledgement");
    assert.ok(!ackSummary.message.includes("getter exploded"));
    assert.equal(ackLock.isHeld(), true);
    assert.equal(ackLock.releaseCount(), 0);

    const failureFactories = [
      () => {
        const err = new SelectedControlPortFailure("timeout");
        Object.defineProperty(err, "stage", {
          get() {
            throw new Error("stage getter exploded");
          },
        });
        return err;
      },
      () =>
        new Proxy(new SelectedControlPortFailure("rejected"), {
          get() {
            throw new Error("brand getter exploded");
          },
        }),
    ];
    for (const makeFailure of failureFactories) {
      const lock = makeGuard();
      const { port } = makePort({
        async control() {
          throw makeFailure();
        },
      });
      const summary = await withRealWatchdog(
        runSelectedControl(
          request({
            selectedIds: ["a"],
            items: [{ id: "a", status: "active" }],
            port,
            guard: lock.guard,
          }),
        ),
        "throwing failure getter summary",
      );
      assert.equal(summary.status, "unconfirmed");
      assert.equal(summary.results[0].status, "unconfirmed");
      assert.equal(summary.results[0].code, "ambiguous");
      assert.ok(!summary.message.includes("getter exploded"));
      assert.equal(lock.isHeld(), true);
      assert.equal(lock.releaseCount(), 0);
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
