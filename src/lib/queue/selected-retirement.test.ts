// @ts-nocheck — exercised at runtime by node --test (type stripping).
import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { NativeQueueController } from "./native-controller.ts";
import {
  toggleSelectedRemoval,
  captureSelectedRemovalTargets,
} from "./selected-removal.ts";

const TEST_ENDPOINT = "http://127.0.0.1:9";
const TEST_TOKEN = "test-only-token-retire-001";
const BACKEND_EPOCH = 73;
const TOKEN_A = "11111111-1111-4111-8111-111111111111";
const TOKEN_B = "22222222-2222-4222-8222-222222222222";
const TOKEN_C = "33333333-3333-4333-8333-333333333333";

const row = (id, incarnation, addedAt) => ({
  id,
  name: `${id}.bin`,
  status: "paused",
  bytesDone: 0,
  bytesTotal: 10,
  speedBps: 0,
  addedAt,
  incarnation,
});

const rows = [
  row("rec-a", TOKEN_A, 11),
  row("rec-b", TOKEN_B, 22),
  row("rec-c", TOKEN_C, 33),
];

const deferred = () => {
  let resolve;
  let reject;
  const promise = new Promise((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
};

const flush = () => new Promise((resolve) => setTimeout(resolve, 0));
const ack = (id) => ({ acknowledged: true, action: "retireRecord", id });

function fixture(initialRows, retireHandler = (args) => ack(args.id), onChange = () => {}) {
  let generation = 0;
  let current = initialRows.map((item) => ({ ...item }));
  const calls = [];
  const retireCalls = [];
  const invoke = async (command, args) => {
    calls.push({ command, args });
    if (command === "connect_surge") {
      generation += 1;
      return current.map((item) => ({ ...item }));
    }
    if (command === "disconnect_surge") return;
    if (command === "list_downloads_snapshot") {
      return {
        epoch: BACKEND_EPOCH,
        streamSeq: 0,
        items: current.map((item) => ({ ...item })),
      };
    }
    if (command === "retire_from_queue_snapshot") {
      retireCalls.push({ generation, args: { ...args } });
      return retireHandler(args, generation);
    }
    return null;
  };
  return {
    controller: new NativeQueueController(invoke, onChange, 60_000),
    calls,
    retireCalls,
  };
}

function captureTargets(visibleRows, selectedRows, connectionKey) {
  let checked = new Map();
  for (const item of selectedRows) {
    checked = toggleSelectedRemoval(checked, item, true, connectionKey);
  }
  return captureSelectedRemovalTargets(checked, visibleRows, connectionKey);
}

function assertNoDeleteDispatches(calls) {
  const forbidden = calls.filter(({ command, args }) => {
    const payload = `${command} ${JSON.stringify(args ?? {})}`;
    return /\/delete|delete_|_delete|file[-_ ]?delete|remove[-_ ]?file|purge/i.test(payload);
  });
  assert.deepEqual(forbidden, [], "must not send /delete or file-delete requests");
}

describe("selected record retirement", () => {
  it("retires captured selected identities sequentially with the same backend epoch", { timeout: 5_000 }, async () => {
    const first = deferred();
    const h = fixture(rows, (args) =>
      args.id === "rec-a" ? first.promise : ack(args.id),
    );
    const c = h.controller;
    let task = null;
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      await c.refresh();
      const connectionKey = c.connectionEpoch();
      const targets = captureTargets(rows, rows.slice(0, 2), connectionKey);
      assert.deepEqual(targets, [
        { id: "rec-a", incarnation: TOKEN_A, connectionKey },
        { id: "rec-b", incarnation: TOKEN_B, connectionKey },
      ]);

      task = c.retireSelected(targets);
      await flush();
      assert.equal(h.retireCalls.length, 1);
      assert.deepEqual(h.retireCalls[0].args, {
        snapshotEpoch: BACKEND_EPOCH,
        id: "rec-a",
        incarnation: TOKEN_A,
      });
      assert.deepEqual(
        c.state.selectedRetire?.results.map((result) => result.status),
        ["requesting", "not-attempted"],
      );

      first.resolve(ack("rec-a"));
      assert.equal(await task, true);
      task = null;

      assert.deepEqual(h.retireCalls.map((call) => call.args), [
        {
          snapshotEpoch: BACKEND_EPOCH,
          id: "rec-a",
          incarnation: TOKEN_A,
        },
        {
          snapshotEpoch: BACKEND_EPOCH,
          id: "rec-b",
          incarnation: TOKEN_B,
        },
      ]);
      assert.deepEqual(
        c.state.selectedRetire?.results.map((result) => result.status),
        ["acknowledged", "acknowledged"],
      );
      assert.ok(
        h.retireCalls.every((call) => call.args.id !== "rec-c"),
        "must not send an unselected target",
      );
      assertNoDeleteDispatches(h.calls);
    } finally {
      first.resolve(ack("rec-a"));
      c.dispose();
      if (task) {
        let timer = null;
        try {
          await Promise.race([
            task,
            new Promise((resolve) => {
              timer = setTimeout(resolve, 1_000);
            }),
          ]);
        } catch {}
        if (timer !== null) clearTimeout(timer);
      }
    }
  });

  it("stops after an uncertain first dispatch without retrying or sending the tail", { timeout: 5_000 }, async () => {
    const first = deferred();
    first.promise.catch(() => {});
    const h = fixture(rows, () => first.promise);
    const c = h.controller;
    let task = null;
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      await c.refresh();
      const targets = captureTargets(rows, rows.slice(0, 2), c.connectionEpoch());
      assert.equal(targets.length, 2);

      task = c.retireSelected(targets);
      await flush();
      assert.equal(h.retireCalls.length, 1);
      first.reject("network");
      assert.equal(await task, false);
      task = null;
      await flush();

      assert.deepEqual(
        c.state.selectedRetire?.results.map((result) => result.status),
        ["unconfirmed", "not-attempted"],
      );
      assert.deepEqual(
        h.retireCalls.map((call) => call.args.id),
        ["rec-a"],
      );
      assert.equal(h.retireCalls.length, 1);
      assertNoDeleteDispatches(h.calls);
    } finally {
      first.reject("network");
      c.dispose();
      if (task) {
        let timer = null;
        try {
          await Promise.race([
            task,
            new Promise((resolve) => {
              timer = setTimeout(resolve, 1_000);
            }),
          ]);
        } catch {}
        if (timer !== null) clearTimeout(timer);
      }
    }
  });

  it("retains previous-connection uncertainty and never sends to a replacement connection", { timeout: 5_000 }, async () => {
    const first = deferred();
    const h = fixture(rows, () => first.promise);
    const c = h.controller;
    let task = null;
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      await c.refresh();
      const targets = captureTargets(rows, rows.slice(0, 2), c.connectionEpoch());
      assert.equal(targets.length, 2);

      task = c.retireSelected(targets);
      await flush();
      assert.equal(h.retireCalls.length, 1);
      assert.equal(h.retireCalls[0].generation, 1);

      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      await c.refresh();
      assert.equal(c.state.selectedRetire?.previousConnection, true);
      assert.deepEqual(
        c.state.selectedRetire?.results.map((result) => result.status),
        ["unconfirmed", "not-attempted"],
      );

      first.resolve(ack("rec-a"));
      assert.equal(await task, false);
      task = null;
      await flush();

      assert.equal(h.retireCalls.length, 1);
      assert.deepEqual(h.retireCalls, [
        {
          generation: 1,
          args: {
            snapshotEpoch: BACKEND_EPOCH,
            id: "rec-a",
            incarnation: TOKEN_A,
          },
        },
      ]);
      assert.equal(c.state.selectedRetire?.previousConnection, true);
      assert.deepEqual(
        c.state.selectedRetire?.results.map((result) => result.status),
        ["unconfirmed", "not-attempted"],
      );
      assertNoDeleteDispatches(h.calls);
    } finally {
      first.resolve(ack("rec-a"));
      c.dispose();
      if (task) {
        let timer = null;
        try {
          await Promise.race([
            task,
            new Promise((resolve) => {
              timer = setTimeout(resolve, 1_000);
            }),
          ]);
        } catch {}
        if (timer !== null) clearTimeout(timer);
      }
    }
  });
});
