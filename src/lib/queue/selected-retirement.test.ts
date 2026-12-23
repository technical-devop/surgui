// @ts-nocheck — exercised at runtime by node --test (type stripping).
import { describe, it, mock } from "node:test";
import assert from "node:assert/strict";
import { NativeQueueController } from "./native-controller.ts";
import {
  toggleSelectedRemoval,
  captureSelectedRemovalTargets,
} from "./selected-removal.ts";

const TEST_ENDPOINT = "http://127.0.0.1:9";
const TEST_TOKEN = "test-only-token-retire-001";
const BACKEND_EPOCH = 73;
const TOKEN_A = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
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

function bounded(promise, label, ms = 1_000) {
  let timer = null;
  return Promise.race([
    Promise.resolve(promise).finally(() => {
      if (timer !== null) {
        clearTimeout(timer);
        timer = null;
      }
    }),
    new Promise((_, reject) => {
      timer = setTimeout(() => {
        timer = null;
        reject(new Error(`timed out waiting for ${label}`));
      }, ms);
    }),
  ]);
}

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

function assertSanitizedSelectedRetire(selectedRetire, error = null) {
  const projected = JSON.stringify({ selectedRetire: selectedRetire ?? null, error });
  for (const forbidden of [
    TOKEN_A,
    TOKEN_B,
    TOKEN_C,
    "rec-a",
    "rec-b",
    "rec-c",
    "rec-a.bin",
    "rec-b.bin",
    "rec-c.bin",
    TEST_ENDPOINT,
    TEST_TOKEN,
  ]) {
    assert.ok(!projected.includes(forbidden), `selected retirement leaked ${forbidden}`);
  }
  if (selectedRetire === null || selectedRetire === undefined) return;
  for (const result of selectedRetire.results) {
    assert.deepEqual(Object.keys(result).sort(), ["index", "status"]);
  }
  assert.deepEqual(
    selectedRetire.results.map((result) => result.index),
    selectedRetire.results.map((_, index) => index),
  );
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

describe("selected retirement controller contracts", () => {
  const TOKEN_D = "44444444-4444-4444-8444-444444444444";

  function mutableFixture(initialRows, options = {}) {
    let generation = 0;
    let current = initialRows.map((item) => ({ ...item }));
    let epoch = options.epoch ?? BACKEND_EPOCH;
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
        return options.legacyList
          ? current.map((item) => ({ ...item }))
          : { epoch, streamSeq: 0, items: current.map((item) => ({ ...item })) };
      }
      if (command === "retire_from_queue_snapshot") {
        retireCalls.push({ generation, args: { ...args } });
        return typeof options.retire === "function"
          ? options.retire(args, generation)
          : ack(args.id);
      }
      return null;
    };
    return {
      controller: new NativeQueueController(invoke, options.onChange ?? (() => {}), 60_000),
      calls,
      retireCalls,
      setRows: (next) => {
        current = next.map((item) => ({ ...item }));
      },
      setEpoch: (next) => {
        epoch = next;
      },
    };
  }

  it("fails closed on a stale row before the initial send and sends nothing", async () => {
    const h = mutableFixture(rows);
    const c = h.controller;
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      await c.refresh();
      const targets = captureTargets(rows, rows.slice(0, 2), c.connectionEpoch());
      h.setRows([rows[0], { ...rows[1], incarnation: TOKEN_D }, rows[2]]);
      await c.refresh();
      assert.equal(await c.retireSelected(targets), false);
      assert.equal(h.retireCalls.length, 0, "stale identity must prevent every send");
      assert.equal(c.state.selectedRetire, null);
      assertNoDeleteDispatches(h.calls);
    } finally {
      c.dispose();
    }
  });

  it("halts without sending the tail when identity changes between dispatches", async () => {
    const first = deferred();
    const h = mutableFixture(rows, {
      retire: (args) => (args.id === "rec-a" ? first.promise : ack(args.id)),
    });
    const c = h.controller;
    let task = null;
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      await c.refresh();
      const targets = captureTargets(rows, rows.slice(0, 2), c.connectionEpoch());
      task = c.retireSelected(targets);
      await flush();
      assert.equal(h.retireCalls.length, 1);
      h.setRows([rows[0], { ...rows[1], incarnation: TOKEN_D }, rows[2]]);
      await c.refresh();
      first.resolve(ack("rec-a"));
      assert.equal(await task, false);
      task = null;
      assert.deepEqual(h.retireCalls.map((call) => call.args.id), ["rec-a"]);
      assert.deepEqual(
        c.state.selectedRetire?.results.map((result) => result.status),
        ["acknowledged", "not-attempted"],
      );
      assertNoDeleteDispatches(h.calls);
    } finally {
      first.resolve(ack("rec-a"));
      if (task) {
        try {
          await task;
        } catch {}
      }
      c.dispose();
    }
  });

  it("rejects duplicate, malformed, oversized and noncanonical input before sending", async () => {
    const h = fixture(rows);
    const c = h.controller;
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      await c.refresh();
      const key = c.connectionEpoch();
      const base = { id: "rec-a", incarnation: TOKEN_A, connectionKey: key };
      const badInputs = [
        null,
        undefined,
        "not-an-array",
        {},
        [],
        [null],
        [[]],
        [{ id: "rec-a", incarnation: TOKEN_A }],
        [{ id: "", incarnation: TOKEN_A, connectionKey: key }],
        [{ id: 123, incarnation: TOKEN_A, connectionKey: key }],
        [{ id: "rec-a", incarnation: TOKEN_A.toUpperCase(), connectionKey: key }],
        [{ id: "rec-a", incarnation: "not-a-token", connectionKey: key }],
        [{ id: "rec-a", incarnation: TOKEN_A, connectionKey: 0 }],
        [{ id: "rec-a", incarnation: TOKEN_A, connectionKey: key + 1 }],
        [{ id: "rec-a", incarnation: TOKEN_A, connectionKey: String(key) }],
        [{ id: "rec-a", incarnation: TOKEN_A, connectionKey: key / 2 }],
        [base, { ...base }],
        [{ id: "missing", incarnation: TOKEN_A, connectionKey: key }],
        [{ id: "rec-a", incarnation: TOKEN_B, connectionKey: key }],
        [
          {
            get id() {
              throw new Error("secret");
            },
            incarnation: TOKEN_A,
            connectionKey: key,
          },
        ],
        Array.from({ length: 101 }, (_, index) => ({
          id: `rec-${index}`,
          incarnation: TOKEN_A,
          connectionKey: key,
        })),
      ];
      assert.notEqual(TOKEN_A.toUpperCase(), TOKEN_A);
      for (const input of badInputs) {
        assert.equal(await c.retireSelected(input), false);
      }
      assert.equal(h.retireCalls.length, 0);
      assert.equal(c.state.selectedRetire, null);
      assert.ok(!JSON.stringify(c.state).includes("secret"));
    } finally {
      c.dispose();
    }
  });

  it("fails closed on stale connection keys, missing backend epochs and epoch changes", async () => {
    const stale = fixture(rows);
    try {
      await stale.controller.connect(TEST_ENDPOINT, TEST_TOKEN);
      await stale.controller.refresh();
      const oldTargets = captureTargets(rows, rows.slice(0, 1), stale.controller.connectionEpoch());
      await stale.controller.connect(TEST_ENDPOINT, TEST_TOKEN);
      await stale.controller.refresh();
      assert.equal(await stale.controller.retireSelected(oldTargets), false);
      assert.equal(stale.retireCalls.length, 0);
    } finally {
      stale.controller.dispose();
    }

    const legacy = mutableFixture(rows, { legacyList: true });
    try {
      await legacy.controller.connect(TEST_ENDPOINT, TEST_TOKEN);
      await legacy.controller.refresh();
      const targets = captureTargets(rows, rows.slice(0, 1), legacy.controller.connectionEpoch());
      assert.equal(await legacy.controller.retireSelected(targets), false);
      assert.equal(legacy.retireCalls.length, 0);
    } finally {
      legacy.controller.dispose();
    }

    const first = deferred();
    const changing = mutableFixture(rows, {
      retire: (args) => (args.id === "rec-a" ? first.promise : ack(args.id)),
    });
    const c = changing.controller;
    let task = null;
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      await c.refresh();
      const targets = captureTargets(rows, rows.slice(0, 2), c.connectionEpoch());
      task = c.retireSelected(targets);
      await flush();
      assert.equal(changing.retireCalls.length, 1);
      changing.setEpoch(BACKEND_EPOCH + 1);
      await c.refresh();
      first.resolve(ack("rec-a"));
      assert.equal(await task, false);
      task = null;
      assert.deepEqual(changing.retireCalls.map((call) => call.args.id), ["rec-a"]);
      assert.deepEqual(
        c.state.selectedRetire?.results.map((result) => result.status),
        ["acknowledged", "not-attempted"],
      );
      assertNoDeleteDispatches(changing.calls);
    } finally {
      first.resolve(ack("rec-a"));
      if (task) {
        try {
          await task;
        } catch {}
      }
      c.dispose();
    }
  });

  it("blocks concurrent single, pause, bulk and selected actions for the whole sequence", async () => {
    const first = deferred();
    const h = fixture(rows, (args) => (args.id === "rec-a" ? first.promise : ack(args.id)));
    const c = h.controller;
    let task = null;
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      await c.refresh();
      const key = c.connectionEpoch();
      const targets = captureTargets(rows, rows.slice(0, 2), key);
      task = c.retireSelected(targets);
      await flush();
      assert.equal(h.retireCalls.length, 1);

      const other = captureTargets(rows, [rows[2]], key);
      assert.equal(await c.retireSelected(other), false);
      assert.equal(await c.pauseSelected([{ id: "rec-c", addedAt: 33 }]), false);
      assert.equal(await c.retireRecord("rec-c", TOKEN_C, key), false);
      await c.control("pause", "rec-c");
      assert.equal(await c.bulkControl("pauseAll"), false);
      assert.equal(
        h.calls.filter((call) =>
          ["pause_from_queue_snapshot", "control_download", "bulk_control"].includes(call.command),
        ).length,
        0,
      );
      assert.equal(h.retireCalls.length, 1);

      first.resolve(ack("rec-a"));
      assert.equal(await task, true);
      task = null;
      assert.deepEqual(
        h.retireCalls.map((call) => call.args.id),
        ["rec-a", "rec-b"],
      );
      assert.deepEqual(
        c.state.selectedRetire?.results.map((result) => result.status),
        ["acknowledged", "acknowledged"],
      );
      assertNoDeleteDispatches(h.calls);
    } finally {
      first.resolve(ack("rec-a"));
      if (task) {
        try {
          await task;
        } catch {}
      }
      c.dispose();
    }
  });

  it("halts when an observer reconnects before dispatch", async () => {
    let c = null;
    let reconnectTask = null;
    const h = fixture(
      rows,
      (args) => ack(args.id),
      (state) => {
        if (
          reconnectTask === null &&
          state.selectedRetire?.results[0]?.status === "requesting"
        ) {
          reconnectTask = c.connect(TEST_ENDPOINT, TEST_TOKEN).then(() => c.refresh());
        }
      },
    );
    c = h.controller;
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      await c.refresh();
      const targets = captureTargets(rows, rows.slice(0, 2), c.connectionEpoch());
      assert.equal(await c.retireSelected(targets), false);
      if (reconnectTask !== null) await reconnectTask;
      assert.equal(h.retireCalls.length, 0);
      assert.equal(c.state.phase, "connected");
      assert.equal(c.state.selectedRetire?.previousConnection, true);
      assert.deepEqual(
        c.state.selectedRetire?.results.map((result) => result.status),
        ["not-attempted", "not-attempted"],
      );
      assert.equal(c.state.selectedRetire?.notice, undefined);
      assertNoDeleteDispatches(h.calls);
    } finally {
      if (reconnectTask !== null) {
        try {
          await reconnectTask;
        } catch {}
      }
      c.dispose();
    }
  });

  it("re-checks connection identity after reading reentrant acknowledgment properties", async () => {
    let c = null;
    let reconnectTask = null;
    const fakeAck = {
      get acknowledged() {
        if (reconnectTask === null) {
          reconnectTask = c.connect(TEST_ENDPOINT, TEST_TOKEN).then(() => c.refresh());
        }
        return true;
      },
      action: "retireRecord",
      id: "rec-a",
    };
    const h = fixture(rows, (args) => (args.id === "rec-a" ? fakeAck : ack(args.id)));
    c = h.controller;
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      await c.refresh();
      const targets = captureTargets(rows, rows.slice(0, 2), c.connectionEpoch());
      assert.equal(await c.retireSelected(targets), false);
      if (reconnectTask !== null) await reconnectTask;
      reconnectTask = null;
      assert.equal(c.state.phase, "connected");
      assert.equal(c.connectionEpoch() > 1, true);
      assert.equal(c.state.selectedRetire?.previousConnection, true);
      assert.deepEqual(
        c.state.selectedRetire?.results.map((result) => result.status),
        ["unconfirmed", "not-attempted"],
      );
      assert.equal(typeof c.state.selectedRetire?.notice, "string");
      assert.match(
        c.state.selectedRetire.notice,
        /selected record removal could not be confirmed/i,
      );
      assert.equal(c.state.error, null);
      assert.equal(h.retireCalls.length, 1);
      assert.equal(h.retireCalls[0].generation, 1);
      assert.deepEqual(h.retireCalls.map((call) => call.args.id), ["rec-a"]);
      assertNoDeleteDispatches(h.calls);
    } finally {
      if (reconnectTask !== null) {
        try {
          await reconnectTask;
        } catch {}
      }
      c.dispose();
    }
  });

  it("clears bounded in-flight state on dispose and ignores late settlement", async () => {
    const pending = deferred();
    const h = fixture(rows, () => pending.promise);
    const c = h.controller;
    let task = null;
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      await c.refresh();
      const targets = captureTargets(rows, rows.slice(0, 2), c.connectionEpoch());
      task = c.retireSelected(targets);
      await flush();
      assert.equal(h.retireCalls.length, 1);
      c.dispose();
      assert.equal(c.state.selectedRetire, null);
      pending.resolve(ack("rec-a"));
      assert.equal(await task, false);
      task = null;
      await flush();
      assert.equal(h.retireCalls.length, 1);
      assert.equal(c.state.selectedRetire, null);
      assertNoDeleteDispatches(h.calls);
    } finally {
      pending.resolve(ack("rec-a"));
      if (task) {
        try {
          await task;
        } catch {}
      }
      c.dispose();
    }
  });

  it("retains previous-connection results until dismissal and preserves unrelated uncertainty", async () => {
    const oldPending = deferred();
    const h = mutableFixture(rows, {
      retire: (args, generation) =>
        generation === 1 ? oldPending.promise : ack(args.id),
    });
    const c = h.controller;
    let oldTask = null;
    let newTask = null;
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      await c.refresh();
      const targets = captureTargets(rows, rows.slice(0, 2), c.connectionEpoch());
      oldTask = c.retireSelected(targets);
      await flush();
      assert.equal(h.retireCalls.length, 1);

      c.state.bulkUncertainties = [
        { id: 777, action: "pauseAll", message: "Unrelated notice" },
      ];
      c.state.bulkUncertaintyOverflow = 2;
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      await c.refresh();
      assert.equal(c.state.selectedRetire?.previousConnection, true);
      assert.deepEqual(
        c.state.selectedRetire?.results.map((result) => result.status),
        ["unconfirmed", "not-attempted"],
      );

      const listCallsBefore = h.calls.filter(
        (call) => call.command === "list_downloads_snapshot",
      ).length;
      const nextTargets = captureTargets(rows, rows.slice(0, 1), c.connectionEpoch());
      assert.equal(await c.retireSelected(nextTargets), false, "unresolved prior outcome must not be overwritten");
      assert.equal(c.state.selectedRetire?.previousConnection, true);
      assert.deepEqual(
        c.state.selectedRetire?.results.map((result) => result.status),
        ["unconfirmed", "not-attempted"],
      );
      assert.equal(h.retireCalls.length, 1);

      oldPending.resolve(ack("rec-a"));
      assert.equal(await oldTask, false);
      oldTask = null;
      await flush();
      assert.equal(h.retireCalls.length, 1);
      assert.equal(h.retireCalls[0].generation, 1);
      assert.equal(c.state.selectedRetire?.previousConnection, true);
      assert.deepEqual(
        c.state.selectedRetire?.results.map((result) => result.status),
        ["unconfirmed", "not-attempted"],
      );
      assert.equal(
        h.calls.filter((call) => call.command === "list_downloads_snapshot").length,
        listCallsBefore,
        "late old settlement must not refresh or touch the replacement",
      );
      assert.equal(c.state.bulkUncertainties?.length, 1);
      assert.equal(c.state.bulkUncertainties?.[0]?.id, 777);
      assert.equal(c.state.bulkUncertaintyOverflow, 2);

      assert.equal(c.dismissSelectedRetire(), true);
      assert.equal(c.state.selectedRetire, null);
      newTask = c.retireSelected(nextTargets);
      assert.equal(await newTask, true);
      newTask = null;
      assert.deepEqual(
        c.state.selectedRetire?.results.map((result) => result.status),
        ["acknowledged"],
      );
      assert.deepEqual(
        h.retireCalls.map((call) => call.generation),
        [1, 2],
      );
      assert.equal(h.retireCalls.length, 2);
      assert.equal(c.state.bulkUncertainties?.[0]?.id, 777);
      assertNoDeleteDispatches(h.calls);
    } finally {
      oldPending.resolve(ack("rec-a"));
      if (oldTask) {
        try {
          await oldTask;
        } catch {}
      }
      if (newTask) {
        try {
          await newTask;
        } catch {}
      }
      c.dispose();
    }
  });

  it("holds exclusion on a never-settling IPC until explicit reconnect and never dispatches the tail", { timeout: 5_000 }, async () => {
    const never = deferred();
    const h = fixture(rows, () => never.promise);
    const c = h.controller;
    let task = null;
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      await c.refresh();
      const targets = captureTargets(rows, rows.slice(0, 2), c.connectionEpoch());
      task = c.retireSelected(targets);
      await flush();
      assert.equal(h.retireCalls.length, 1);
      assert.equal(h.retireCalls[0].generation, 1);
      assert.equal(h.retireCalls[0].args.id, "rec-a");

      const other = captureTargets(rows, [rows[2]], c.connectionEpoch());
      assert.equal(await c.retireSelected(other), false, "pending IPC must keep exclusion held");
      assert.equal(h.retireCalls.length, 1);

      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      await c.refresh();
      assert.equal(c.state.phase, "connected");
      assert.equal(c.state.selectedRetire?.previousConnection, true);
      assert.deepEqual(
        c.state.selectedRetire?.results.map((result) => result.status),
        ["unconfirmed", "not-attempted"],
      );
      assert.equal(typeof c.state.selectedRetire?.notice, "string");
      assert.match(
        c.state.selectedRetire.notice,
        /selected record removal could not be confirmed/i,
      );

      const replacement = captureTargets(rows, rows.slice(0, 1), c.connectionEpoch());
      assert.equal(await c.retireSelected(replacement), false, "unresolved prior outcome must block replacement");
      await flush();
      assert.equal(h.retireCalls.length, 1);
      assert.equal(h.retireCalls[0].generation, 1);
      assert.deepEqual(h.retireCalls.map((call) => call.args.id), ["rec-a"]);
      assert.equal(c.state.selectedRetire?.previousConnection, true);
      assert.deepEqual(
        c.state.selectedRetire?.results.map((result) => result.status),
        ["unconfirmed", "not-attempted"],
      );
      assertNoDeleteDispatches(h.calls);
    } finally {
      c.dispose();
    }
  });

  it("sanitizes and deep-clones every projected selected retirement snapshot", async () => {
    const snapshots = [];
    const first = deferred();
    const h = fixture(
      rows,
      (args) => (args.id === "rec-a" ? first.promise : ack(args.id)),
      (state) => snapshots.push(state),
    );
    const c = h.controller;
    let task = null;
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      await c.refresh();
      const targets = captureTargets(rows, rows.slice(0, 2), c.connectionEpoch());
      task = c.retireSelected(targets);
      await flush();
      const requesting = snapshots.find(
        (snapshot) => snapshot.selectedRetire?.results[0]?.status === "requesting",
      );
      assert.ok(requesting);
      requesting.selectedRetire.results[0].status = "unconfirmed";
      assert.equal(
        c.state.selectedRetire?.results[0]?.status,
        "requesting",
        "observer snapshots must be deep clones",
      );
      first.resolve(ack("rec-a"));
      assert.equal(await task, true);
      task = null;

      assert.ok(
        snapshots.some(
          (snapshot) => snapshot.selectedRetire?.results[0]?.status === "acknowledged",
        ),
      );
      for (const snapshot of snapshots) {
        if (!snapshot.selectedRetire) continue;
        const projected = JSON.stringify(snapshot.selectedRetire);
        for (const forbidden of [
          TOKEN_A,
          TOKEN_B,
          "rec-a",
          "rec-b",
          "rec-a.bin",
          "rec-b.bin",
          TEST_ENDPOINT,
          TEST_TOKEN,
        ]) {
          assert.ok(!projected.includes(forbidden), `snapshot leaked ${forbidden}`);
        }
        for (const result of snapshot.selectedRetire.results) {
          assert.deepEqual(Object.keys(result).sort(), ["index", "status"]);
        }
        assert.deepEqual(
          snapshot.selectedRetire.results.map((result) => result.index),
          snapshot.selectedRetire.results.map((_, index) => index),
        );
      }
    } finally {
      first.resolve(ack("rec-a"));
      if (task) {
        try {
          await task;
        } catch {}
      }
      c.dispose();
    }

    const secret = `https://private.example/secret file.bin /home/private/rec-a.bin ${TOKEN_A}`;
    const failureSnapshots = [];
    const failing = fixture(
      rows,
      async () => {
        throw secret;
      },
      (state) => failureSnapshots.push(state),
    );
    const fc = failing.controller;
    try {
      await fc.connect(TEST_ENDPOINT, TEST_TOKEN);
      await fc.refresh();
      const targets = captureTargets(rows, rows.slice(0, 1), fc.connectionEpoch());
      assert.equal(await fc.retireSelected(targets), false);
      assert.deepEqual(
        fc.state.selectedRetire?.results.map((result) => result.status),
        ["unconfirmed"],
      );
      assert.ok(!JSON.stringify(fc.state.selectedRetire).includes(secret));
      assert.ok(!JSON.stringify(fc.state.selectedRetire).includes(TOKEN_A));
      assert.ok(!(fc.state.error ?? "").includes(secret));
      assert.ok(!(fc.state.error ?? "").includes("private.example"));
      assert.ok(!(fc.state.error ?? "").includes(TOKEN_A));
      for (const snapshot of failureSnapshots) {
        if (!snapshot.selectedRetire) continue;
        assert.ok(!JSON.stringify(snapshot.selectedRetire).includes(secret));
      }
      assertNoDeleteDispatches(failing.calls);
    } finally {
      fc.dispose();
    }
  });
});

describe("selected retirement safety contracts", () => {
  const assertFixedNotice = (notice, secrets = []) => {
    assert.equal(typeof notice, "string");
    assert.match(notice, /selected record removal could not be confirmed/i);
    assert.match(notice, /may have completed/i);
    assert.match(notice, /nothing was retried automatically/i);
    assert.doesNotMatch(notice, /nothing was removed/i);
    assert.doesNotMatch(notice, /try again|update the daemon|untouched/i);
    for (const secret of secrets) {
      assert.ok(!notice.includes(secret), `notice leaked ${secret}`);
    }
  };

  it("reserves exclusion before target getters so synchronous reentrant actions cannot overlap", async () => {
    const h = fixture(rows);
    const c = h.controller;
    const innerCalls = [];
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      await c.refresh();
      const key = c.connectionEpoch();
      const otherTargets = captureTargets(rows, [rows[2]], key);
      const reentrantTargets = [
        {
          get id() {
            if (innerCalls.length === 0) {
              innerCalls.push(
                c.retireSelected(otherTargets),
                c.retireRecord("rec-c", TOKEN_C, key),
                c.pauseSelected([{ id: "rec-c", addedAt: 33 }]),
                c.control("pause", "rec-c"),
                c.bulkControl("pauseAll"),
              );
            }
            return "rec-a";
          },
          incarnation: TOKEN_A,
          connectionKey: key,
        },
        { id: "rec-b", incarnation: TOKEN_B, connectionKey: key },
      ];

      assert.equal(await c.retireSelected(reentrantTargets), true);
      assert.deepEqual(await Promise.all(innerCalls), [false, false, false, undefined, false]);
      assert.deepEqual(h.retireCalls.map((call) => call.args.id), ["rec-a", "rec-b"]);
      assert.deepEqual(
        c.state.selectedRetire?.results.map((result) => result.status),
        ["acknowledged", "acknowledged"],
      );
      assert.equal(
        h.calls.filter(({ command }) =>
          ["pause_from_queue_snapshot", "control_download", "bulk_control"].includes(command),
        ).length,
        0,
      );
      assertNoDeleteDispatches(h.calls);

      assert.equal(await c.retireRecord("rec-c", TOKEN_C, key), true);
      assert.deepEqual(
        h.retireCalls.map((call) => call.args.id),
        ["rec-a", "rec-b", "rec-c"],
      );
      assertNoDeleteDispatches(h.calls);
    } finally {
      c.dispose();
    }
  });

  it("releases reserved exclusion when a target getter throws after reentrant action attempts", async () => {
    const h = fixture(rows);
    const c = h.controller;
    const innerCalls = [];
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      await c.refresh();
      const key = c.connectionEpoch();
      const hostileTargets = [
        {
          get id() {
            if (innerCalls.length === 0) {
              innerCalls.push(
                c.pauseSelected([{ id: "rec-c", addedAt: 33 }]),
                c.bulkControl("pauseAll"),
              );
            }
            throw new Error("secret-getter");
          },
          incarnation: TOKEN_A,
          connectionKey: key,
        },
      ];

      assert.equal(await c.retireSelected(hostileTargets), false);
      assert.deepEqual(await Promise.all(innerCalls), [false, false]);
      assert.equal(h.retireCalls.length, 0);
      assert.equal(c.state.selectedRetire, null);
      assert.ok(!JSON.stringify(c.state).includes("secret-getter"));
      assert.equal(
        h.calls.filter(({ command }) =>
          ["pause_from_queue_snapshot", "control_download", "bulk_control"].includes(command),
        ).length,
        0,
      );

      const validTargets = captureTargets(rows, rows.slice(0, 2), key);
      assert.equal(await c.retireSelected(validTargets), true);
      assert.deepEqual(h.retireCalls.map((call) => call.args.id), ["rec-a", "rec-b"]);
      assertNoDeleteDispatches(h.calls);
    } finally {
      c.dispose();
    }
  });

  it("reports only fixed sanitized unconfirmed wording for every post-dispatch failure", async () => {
    const rawSecret = `raw-server-detail /home/private/file.bin ${TOKEN_A}`;
    const failureFactories = [
      ["unsupported", () => { throw `RetireUnsupported ${rawSecret}`; }],
      ["superseded", () => { throw `Superseded ${rawSecret}`; }],
      ["timeout", () => { throw `Timeout ${rawSecret}`; }],
      ["unknown", () => { throw `UnknownFailure ${rawSecret}`; }],
      ["malformed-missing-action", () => ({ acknowledged: true, id: "rec-a" })],
      ["malformed-wrong-id", () => ({ acknowledged: true, action: "retireRecord", id: "rec-b" })],
      [
        "malformed-getter",
        () => ({
          get acknowledged() {
            throw new Error(rawSecret);
          },
        }),
      ],
    ];
    const forbidden = [
      rawSecret,
      "RetireUnsupported",
      "Superseded",
      "Timeout",
      "UnknownFailure",
      "raw-server-detail",
      "private",
      TOKEN_A,
    ];

    for (const [label, failure] of failureFactories) {
      const h = fixture(rows, failure);
      const c = h.controller;
      try {
        await c.connect(TEST_ENDPOINT, TEST_TOKEN);
        await c.refresh();
        const targets = captureTargets(rows, rows.slice(0, 2), c.connectionEpoch());
        const listBefore = h.calls.filter(
          (call) => call.command === "list_downloads_snapshot",
        ).length;

        assert.equal(await c.retireSelected(targets), false, label);
        assert.deepEqual(
          c.state.selectedRetire?.results.map((result) => result.status),
          ["unconfirmed", "not-attempted"],
          label,
        );
        assert.deepEqual(h.retireCalls.map((call) => call.args.id), ["rec-a"], label);
        assert.equal(
          h.calls.filter((call) => call.command === "list_downloads_snapshot").length,
          listBefore,
          `${label} must not refresh without an acknowledged item`,
        );
        const notice = c.state.selectedRetire?.notice;
        assertFixedNotice(notice, forbidden);
        if (c.state.error !== null) {
          assert.equal(c.state.error, notice, `${label} error must use only fixed wording`);
          assertFixedNotice(c.state.error, forbidden);
        }
        const selectedJson = JSON.stringify(c.state.selectedRetire);
        for (const marker of forbidden) {
          assert.ok(!selectedJson.includes(marker), `${label} selected state leaked ${marker}`);
        }
        assertNoDeleteDispatches(h.calls);
      } finally {
        c.dispose();
      }
    }
  });

  it("keeps a fixed unconfirmed notice and per-item statuses after an earlier ack across refresh", async () => {
    const rawSecret = `retire secret /private/path ${TOKEN_A}`;
    const failureFactories = [
      ["unsupported", () => { throw `RetireUnsupported ${rawSecret}`; }],
      ["superseded", () => { throw `Superseded ${rawSecret}`; }],
      ["timeout", () => { throw `Timeout ${rawSecret}`; }],
      ["unknown", () => { throw `UnknownFailure ${rawSecret}`; }],
      ["malformed", () => ({ acknowledged: true, action: "retireRecord", id: "rec-c" })],
      ["rejection", () => Promise.reject(new Error(`Rejected ${rawSecret}`))],
    ];
    const forbidden = [
      rawSecret,
      "RetireUnsupported",
      "Superseded",
      "Timeout",
      "UnknownFailure",
      "Rejected",
      "private/path",
      TOKEN_A,
    ];

    for (const [label, failure] of failureFactories) {
      const h = fixture(rows, (args) => {
        if (args.id === "rec-a") return ack("rec-a");
        if (args.id === "rec-b") return failure();
        return ack(args.id);
      });
      const c = h.controller;
      try {
        await c.connect(TEST_ENDPOINT, TEST_TOKEN);
        await c.refresh();
        const targets = captureTargets(rows, rows.slice(0, 3), c.connectionEpoch());
        const listBefore = h.calls.filter(
          (call) => call.command === "list_downloads_snapshot",
        ).length;

        assert.equal(await c.retireSelected(targets), false, label);
        assert.equal(
          h.calls.filter((call) => call.command === "list_downloads_snapshot").length,
          listBefore,
          `${label} selected retirement must not trigger a list refresh`,
        );
        assert.deepEqual(h.retireCalls.map((call) => call.args.id), ["rec-a", "rec-b"], label);
        assert.deepEqual(
          c.state.selectedRetire?.results.map((result) => result.status),
          ["acknowledged", "unconfirmed", "not-attempted"],
          label,
        );
        const notice = c.state.selectedRetire?.notice;
        assertFixedNotice(notice, forbidden);
        assert.doesNotMatch(
          notice,
          /nothing was removed|entire selection|whole selection|untouched/i,
          label,
        );
        const selectedJson = JSON.stringify(c.state.selectedRetire);
        for (const marker of forbidden) {
          assert.ok(!selectedJson.includes(marker), `${label} selected state leaked ${marker}`);
        }
        assert.ok(!(c.state.error ?? "").includes(rawSecret), label);

        await c.refresh();
        assert.equal(
          h.calls.filter((call) => call.command === "list_downloads_snapshot").length,
          listBefore + 1,
          `${label} explicit manual refresh must perform one list read`,
        );
        assert.equal(c.state.selectedRetire?.notice, notice, `${label} notice must survive refresh`);
        assert.deepEqual(
          c.state.selectedRetire?.results.map((result) => result.status),
          ["acknowledged", "unconfirmed", "not-attempted"],
          label,
        );
        assert.equal(c.state.selectedRetire?.previousConnection, undefined, label);
        assert.equal(h.retireCalls.length, 2, `${label} must not retry`);
        assertNoDeleteDispatches(h.calls);
      } finally {
        c.dispose();
      }
    }
  });

  it("does not clear an existing unrelated error or notices when selected retirement reconciles", async () => {
    const h = fixture(rows, (args) =>
      args.id === "rec-a"
        ? ack("rec-a")
        : { acknowledged: true, action: "retireRecord", id: "wrong" },
    );
    const c = h.controller;
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      await c.refresh();
      c.state.error = "Existing unrelated user error";
      c.state.bulkUncertainties = [
        { id: 777, action: "pauseAll", message: "Unrelated notice" },
      ];
      c.state.bulkUncertaintyOverflow = 2;
      const listBefore = h.calls.filter(
        (call) => call.command === "list_downloads_snapshot",
      ).length;

      const partialTargets = captureTargets(rows, rows.slice(0, 2), c.connectionEpoch());
      assert.equal(await c.retireSelected(partialTargets), false);
      assert.equal(c.state.error, "Existing unrelated user error");
      assert.equal(
        h.calls.filter((call) => call.command === "list_downloads_snapshot").length,
        listBefore,
        "automatic refresh must be deferred instead of clearing the unrelated error",
      );
      assert.deepEqual(
        c.state.selectedRetire?.results.map((result) => result.status),
        ["acknowledged", "unconfirmed"],
      );
      assertFixedNotice(c.state.selectedRetire?.notice);
      assert.deepEqual(c.state.bulkUncertainties, [
        { id: 777, action: "pauseAll", message: "Unrelated notice" },
      ]);
      assert.equal(c.state.bulkUncertaintyOverflow, 2);
      assert.deepEqual(h.retireCalls.map((call) => call.args.id), ["rec-a", "rec-b"]);

      assert.equal(c.dismissSelectedRetire(), true);
      const acknowledgedTargets = captureTargets(rows, rows.slice(0, 1), c.connectionEpoch());
      assert.equal(await c.retireSelected(acknowledgedTargets), true);
      assert.equal(c.state.error, "Existing unrelated user error");
      assert.equal(
        h.calls.filter((call) => call.command === "list_downloads_snapshot").length,
        listBefore,
        "an all-acknowledged action must also defer refresh rather than clear the unrelated error",
      );
      assert.deepEqual(
        c.state.selectedRetire?.results.map((result) => result.status),
        ["acknowledged"],
      );
      assert.equal(c.state.selectedRetire?.notice, undefined);
      assert.deepEqual(c.state.bulkUncertainties, [
        { id: 777, action: "pauseAll", message: "Unrelated notice" },
      ]);
      assert.equal(c.state.bulkUncertaintyOverflow, 2);
      assert.deepEqual(h.retireCalls.map((call) => call.args.id), ["rec-a", "rec-b", "rec-a"]);
      assertNoDeleteDispatches(h.calls);
    } finally {
      c.dispose();
    }
  });

  it("overlaps a held manual refresh without selected action starting or waiting on another read", { timeout: 5_000 }, async () => {
    let held = null;
    let holdNext = false;
    let listCalls = 0;
    const current = rows.map((item) => ({ ...item }));
    const calls = [];
    const retireCalls = [];
    const invoke = async (command, args) => {
      calls.push({ command, args });
      if (command === "connect_surge") return current.map((item) => ({ ...item }));
      if (command === "disconnect_surge") return;
      if (command === "list_downloads_snapshot") {
        listCalls += 1;
        if (holdNext) {
          holdNext = false;
          return held.promise;
        }
        return {
          epoch: BACKEND_EPOCH,
          streamSeq: 0,
          items: current.map((item) => ({ ...item })),
        };
      }
      if (command === "retire_from_queue_snapshot") {
        retireCalls.push({ args: { ...args } });
        return ack(args.id);
      }
      return null;
    };
    const c = new NativeQueueController(invoke, () => {}, 60_000);
    const snapshot = () => ({
      epoch: BACKEND_EPOCH,
      streamSeq: 0,
      items: current.map((item) => ({ ...item })),
    });
    let refreshTask = null;
    let task = null;
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      await c.refresh();
      const listBefore = listCalls;
      const targets = captureTargets(rows, rows.slice(0, 2), c.connectionEpoch());

      held = deferred();
      holdNext = true;
      refreshTask = c.refresh();
      await flush();
      assert.equal(listCalls, listBefore + 1, "manual refresh starts one held list read");
      assert.equal(c.state.refreshing, true);

      task = c.retireSelected(targets);
      await flush();
      assert.equal(
        await bounded(task, "selected action overlapping held manual refresh"),
        true,
        "selected retirement must not wait on an unrelated held refresh",
      );
      task = null;
      assert.equal(listCalls, listBefore + 1, "selected retirement must not start another read");
      assert.equal(c.state.refreshing, true, "held manual refresh remains in flight");
      assert.deepEqual(
        c.state.selectedRetire?.results.map((result) => result.status),
        ["acknowledged", "acknowledged"],
      );
      assert.deepEqual(retireCalls.map((call) => call.args.id), ["rec-a", "rec-b"]);

      c.state.error = "Unrelated error while refresh held";
      held.resolve(snapshot());
      await bounded(refreshTask, "held successful manual refresh");
      refreshTask = null;
      assert.equal(
        c.state.error,
        null,
        "restored baseline refresh success clears the error field",
      );
      assert.equal(c.state.refreshing, false);
      assert.equal(listCalls, listBefore + 1);

      held = deferred();
      holdNext = true;
      refreshTask = c.refresh();
      await flush();
      c.state.error = "Unrelated error while refresh held";
      held.reject(new Error("boom"));
      await bounded(refreshTask, "held failed manual refresh");
      refreshTask = null;
      assert.equal(
        c.state.error,
        "Refresh failed. Check the connection and retry.",
        "restored baseline refresh failure maps its own safe error",
      );
      assert.equal(c.state.refreshing, false);
      assert.equal(listCalls, listBefore + 2);
      assert.equal(c.state.items.length, 3);
      assertNoDeleteDispatches(calls);
    } finally {
      if (held) held.resolve(snapshot());
      if (refreshTask) {
        try {
          await bounded(refreshTask, "manual refresh cleanup");
        } catch {}
      }
      if (task) {
        try {
          await bounded(task, "selected retirement cleanup");
        } catch {}
      }
      c.dispose();
    }
  });

});

describe("selected retirement bounded bulk regression", () => {
  it(
    "caps unresolved retirement IPC at eight across reconnects and frees a slot only for a new explicit request",
    { timeout: 5_000 },
    async () => {
      const pending = [];
      const h = fixture(rows, (args, generation) => {
        const slot = deferred();
        pending.push({ slot, generation, args: { ...args } });
        return slot.promise;
      });
      const c = h.controller;
      const tasks = [];
      try {
        for (let index = 0; index < 8; index += 1) {
          await c.connect(TEST_ENDPOINT, TEST_TOKEN);
          if (index > 0) {
            assert.equal(c.state.selectedRetire?.previousConnection, true);
            assert.equal(c.dismissSelectedRetire(), true);
            assert.equal(c.state.selectedRetire, null);
          }
          await c.refresh();
          const key = c.connectionEpoch();
          assert.equal(key, index + 1);
          const targets = captureTargets(rows, [rows[0]], key);
          assert.equal(targets.length, 1);
          const task = c.retireSelected(targets);
          tasks.push(task);
          await flush();
          assert.equal(h.retireCalls.length, index + 1);
          assert.equal(h.retireCalls[index].generation, key);
          assert.deepEqual(h.retireCalls[index].args, {
            snapshotEpoch: BACKEND_EPOCH,
            id: "rec-a",
            incarnation: TOKEN_A,
          });
          assert.equal(pending.length, index + 1);
          assert.deepEqual(c.state.selectedRetire, {
            running: true,
            results: [{ index: 0, status: "requesting" }],
          });
        }
        assert.equal(pending.length, 8);
        assert.equal(h.retireCalls.length, 8);

        await c.connect(TEST_ENDPOINT, TEST_TOKEN);
        assert.equal(c.state.selectedRetire?.previousConnection, true);
        assert.equal(c.dismissSelectedRetire(), true);
        assert.equal(c.state.selectedRetire, null);
        await c.refresh();
        const ninthKey = c.connectionEpoch();
        assert.equal(ninthKey, 9);
        const ninthTargets = captureTargets(rows, [rows[0]], ninthKey);
        const ninthTask = c.retireSelected(ninthTargets);
        tasks.push(ninthTask);
        await flush();
        assert.equal(
          h.retireCalls.length,
          8,
          "ninth unresolved retirement must fail closed before dispatch",
        );
        assert.equal(pending.length, 8, "rejected ninth must not create an IPC");
        assert.equal(await bounded(ninthTask, "ninth cap rejection"), false);
        assert.equal(c.state.selectedRetire, null);
        assertSanitizedSelectedRetire(c.state.selectedRetire, c.state.error);

        const listCount = () =>
          h.calls.filter((call) => call.command === "list_downloads_snapshot").length;
        const lateRetireCalls = h.retireCalls.length;
        const lateListCalls = listCount();
        const lateError = c.state.error;
        pending[0].slot.resolve(ack("rec-a"));
        assert.equal(await bounded(tasks[0], "first late retirement"), false);
        await flush();
        assert.equal(h.retireCalls.length, lateRetireCalls, "late outcome must not retry");
        assert.equal(listCount(), lateListCalls, "late outcome must not refresh");
        assert.equal(c.connectionEpoch(), ninthKey, "late outcome must not change the connection");
        assert.equal(c.state.selectedRetire, null);
        assert.equal(c.state.error, lateError);

        const newTargets = captureTargets(rows, [rows[0]], c.connectionEpoch());
        const newTask = c.retireSelected(newTargets);
        tasks.push(newTask);
        await flush();
        assert.equal(
          h.retireCalls.length,
          9,
          "only a new explicit request may occupy the single freed slot, exactly once",
        );
        assert.equal(h.retireCalls[8].generation, ninthKey);
        assert.deepEqual(h.retireCalls[8].args, {
          snapshotEpoch: BACKEND_EPOCH,
          id: "rec-a",
          incarnation: TOKEN_A,
        });
        assert.equal(pending.length, 9);
        assert.equal(pending[8].generation, ninthKey);
        assert.deepEqual(c.state.selectedRetire, {
          running: true,
          results: [{ index: 0, status: "requesting" }],
        });
        assertSanitizedSelectedRetire(c.state.selectedRetire, c.state.error);

        await c.connect(TEST_ENDPOINT, TEST_TOKEN);
        assert.equal(c.state.selectedRetire?.previousConnection, true);
        assert.equal(c.dismissSelectedRetire(), true);
        assert.equal(c.state.selectedRetire, null);
        await c.refresh();
        const tenthKey = c.connectionEpoch();
        assert.equal(tenthKey, 10);
        const tenthTargets = captureTargets(rows, [rows[0]], tenthKey);
        const tenthTask = c.retireSelected(tenthTargets);
        tasks.push(tenthTask);
        await flush();
        assert.equal(
          h.retireCalls.length,
          9,
          "the new unresolved request keeps the cap full across reconnect and dismissal",
        );
        assert.equal(await bounded(tenthTask, "tenth cap rejection"), false);
        assert.equal(pending.length, 9);
        assert.equal(c.state.selectedRetire, null);
        assertSanitizedSelectedRetire(c.state.selectedRetire, c.state.error);

        const lateCurrentError = c.state.error;
        const lateCurrentLists = listCount();
        pending[1].slot.resolve(ack("rec-a"));
        assert.equal(await bounded(tasks[1], "second late retirement"), false);
        await flush();
        assert.equal(h.retireCalls.length, 9, "late outcome must neither retry nor occupy a slot");
        assert.equal(listCount(), lateCurrentLists, "late outcome must not refresh the current connection");
        assert.equal(c.connectionEpoch(), tenthKey);
        assert.equal(c.state.selectedRetire, null);
        assert.equal(c.state.error, lateCurrentError);

        assert.deepEqual(
          h.retireCalls.map((call) => call.generation),
          [1, 2, 3, 4, 5, 6, 7, 8, 9],
        );
        assert.deepEqual(
          h.retireCalls.map((call) => call.args.id),
          ["rec-a", "rec-a", "rec-a", "rec-a", "rec-a", "rec-a", "rec-a", "rec-a", "rec-a"],
        );
        assert.ok(
          h.retireCalls.every((call) => call.args.id !== "rec-c"),
          "must never send an unselected request",
        );
        assert.equal(
          h.calls.filter(({ command }) =>
            ![
              "connect_surge",
              "disconnect_surge",
              "list_downloads_snapshot",
              "retire_from_queue_snapshot",
            ].includes(command),
          ).length,
          0,
          "must not send file or unrelated queue actions",
        );
        assertNoDeleteDispatches(h.calls);

        c.dispose();
        assert.equal(c.state.selectedRetire, null);
        const retireCallsAtDispose = h.retireCalls.length;
        const listCallsAtDispose = listCount();
        for (const entry of pending) entry.slot.resolve(ack(entry.args.id));
        const settled = await Promise.all(
          tasks.map((task) => bounded(task, "selected retirement teardown", 750)),
        );
        assert.ok(
          settled.every((value) => value === false),
          "teardown must settle every held retirement as failed without dispatch",
        );
        await flush();
        assert.equal(
          h.retireCalls.length,
          retireCallsAtDispose,
          "late settlement after teardown must not dispatch",
        );
        assert.equal(
          listCount(),
          listCallsAtDispose,
          "late settlement after teardown must not refresh",
        );
      } finally {
        c.dispose();
        for (const entry of pending) entry.slot.resolve(ack(entry.args.id));
        await Promise.allSettled(
          tasks.map((task) => bounded(task, "selected retirement cleanup", 750)),
        );
      }
    },
  );

  it(
    "fully acknowledged selected retirement triggers no special list refresh and leaves ordinary refresh unchanged",
    { timeout: 5_000 },
    async () => {
      mock.timers.enable({ apis: ["setInterval"] });
      const h = fixture(rows);
      const c = h.controller;
      try {
        await c.connect(TEST_ENDPOINT, TEST_TOKEN);
        await c.refresh();
        const listCount = () =>
          h.calls.filter((call) => call.command === "list_downloads_snapshot").length;
        const listBefore = listCount();
        const targets = captureTargets(rows, rows.slice(0, 2), c.connectionEpoch());
        assert.equal(targets.length, 2);

        assert.equal(await c.retireSelected(targets), true);
        assert.equal(
          listCount(),
          listBefore,
          "fully acknowledged selected retirement must not trigger a special bulk-action list refresh",
        );
        assert.equal(c.state.refreshing, false);
        assert.deepEqual(
          c.state.selectedRetire?.results.map((result) => result.status),
          ["acknowledged", "acknowledged"],
        );
        assert.equal(c.state.selectedRetire?.running, false);
        assert.equal(c.state.selectedRetire?.notice, undefined);
        assertSanitizedSelectedRetire(c.state.selectedRetire, c.state.error);

        await new Promise((resolve) => setTimeout(resolve, 25));
        assert.equal(
          listCount(),
          listBefore,
          "no delayed special refresh may appear before the ordinary 60s periodic refresh",
        );
        assert.deepEqual(
          h.retireCalls.map((call) => call.args.id),
          ["rec-a", "rec-b"],
        );
        assert.equal(h.retireCalls.length, 2, "must not retry or send unselected requests");
        assert.equal(
          h.calls.filter(({ command }) =>
            ![
              "connect_surge",
              "disconnect_surge",
              "list_downloads_snapshot",
              "retire_from_queue_snapshot",
            ].includes(command),
          ).length,
          0,
          "must not send file or unrelated queue actions",
        );
        assertNoDeleteDispatches(h.calls);

        await c.refresh();
        assert.equal(
          listCount(),
          listBefore + 1,
          "ordinary manual refresh must remain available and perform one list read",
        );
        assert.equal(h.retireCalls.length, 2, "manual refresh must not retry selected retirement");
        assert.deepEqual(
          h.retireCalls.map((call) => call.args.id),
          ["rec-a", "rec-b"],
        );
        assertNoDeleteDispatches(h.calls);

        mock.timers.tick(60_000);
        await new Promise((resolve) => setImmediate(resolve));
        await new Promise((resolve) => setImmediate(resolve));
        assert.equal(
          listCount(),
          listBefore + 2,
          "ordinary 60s periodic refresh must remain scheduled and unchanged",
        );
        assert.equal(
          h.retireCalls.length,
          2,
          "ordinary periodic refresh must not retry selected retirement",
        );
        assert.deepEqual(
          h.retireCalls.map((call) => call.args.id),
          ["rec-a", "rec-b"],
        );
        assert.equal(
          h.calls.filter(({ command }) =>
            ![
              "connect_surge",
              "disconnect_surge",
              "list_downloads_snapshot",
              "retire_from_queue_snapshot",
            ].includes(command),
          ).length,
          0,
          "must not send file or unrelated queue actions",
        );
        assertNoDeleteDispatches(h.calls);
      } finally {
        c.dispose();
        mock.timers.reset();
      }
    },
  );
});

describe("shared retirement cap regression", () => {
  it(
    "shares one unresolved retirement cap between single and selected requests across reconnects",
    { timeout: 5_000 },
    async () => {
      const pending = [];
      const h = fixture(rows, (args) => {
        const slot = deferred();
        pending.push({ slot, args: { ...args } });
        return slot.promise;
      });
      const c = h.controller;
      const tasks = [];
      const listCount = () =>
        h.calls.filter((call) => call.command === "list_downloads_snapshot").length;
      try {
        for (let index = 0; index < 8; index += 1) {
          await c.connect(TEST_ENDPOINT, TEST_TOKEN);
          const key = c.connectionEpoch();
          assert.equal(key, index + 1);
          if (c.state.selectedRetire) {
            assert.equal(c.state.selectedRetire.previousConnection, true);
            assert.equal(c.dismissSelectedRetire(), true);
          }
          await c.refresh();
          const task =
            index % 2 === 0
              ? c.retireRecord("rec-a", TOKEN_A, key)
              : c.retireSelected(captureTargets(rows, [rows[0]], key));
          tasks.push(task);
          await flush();
          assert.equal(h.retireCalls.length, index + 1);
          assert.equal(h.retireCalls[index].generation, key);
          assert.deepEqual(h.retireCalls[index].args, {
            snapshotEpoch: BACKEND_EPOCH,
            id: "rec-a",
            incarnation: TOKEN_A,
          });
          assert.equal(pending.length, index + 1);
          if (index % 2 === 0) {
            assert.equal(c.state.controllingId, "rec-a");
          } else {
            assert.equal(c.state.selectedRetire?.running, true);
            assert.deepEqual(
              c.state.selectedRetire?.results.map((result) => result.status),
              ["requesting"],
            );
          }
        }

        await c.connect(TEST_ENDPOINT, TEST_TOKEN);
        assert.equal(c.state.selectedRetire?.previousConnection, true);
        assert.equal(c.dismissSelectedRetire(), true);
        await c.refresh();
        const ninthKey = c.connectionEpoch();
        assert.equal(ninthKey, 9);

        const ninthSingle = c.retireRecord("rec-a", TOKEN_A, ninthKey);
        tasks.push(ninthSingle);
        await flush();
        assert.equal(h.retireCalls.length, 8, "ninth single must fail closed before IPC");
        assert.equal(pending.length, 8);
        assert.equal(await bounded(ninthSingle, "ninth single"), false);

        const ninthSelected = c.retireSelected(captureTargets(rows, [rows[0]], ninthKey));
        tasks.push(ninthSelected);
        await flush();
        assert.equal(h.retireCalls.length, 8, "ninth selected must fail closed before IPC");
        assert.equal(pending.length, 8);
        assert.equal(await bounded(ninthSelected, "ninth selected"), false);
        assertNoDeleteDispatches(h.calls);

        const listsBeforeOldOutcome = listCount();
        const errorBeforeOldOutcome = c.state.error;
        pending[0].slot.resolve(ack("rec-a"));
        assert.equal(await bounded(tasks[0], "stale old single"), false);
        await flush();
        assert.equal(h.retireCalls.length, 8, "stale outcome must not retry");
        assert.equal(pending.length, 8, "stale outcome must not dispatch");
        assert.equal(listCount(), listsBeforeOldOutcome, "stale outcome must not refresh");
        assert.equal(c.connectionEpoch(), ninthKey, "stale outcome must not change connection");
        assert.equal(c.state.error, errorBeforeOldOutcome, "stale outcome must not mutate error");

        const refill = c.retireSelected(captureTargets(rows, [rows[1]], ninthKey));
        tasks.push(refill);
        await flush();
        assert.equal(h.retireCalls.length, 9, "fresh explicit action takes exactly one freed slot");
        assert.equal(h.retireCalls[8].generation, ninthKey);
        assert.deepEqual(h.retireCalls[8].args, {
          snapshotEpoch: BACKEND_EPOCH,
          id: "rec-b",
          incarnation: TOKEN_B,
        });
        assert.equal(pending.length, 9);
        assert.equal(c.state.selectedRetire?.running, true);

        const blockedSingle = c.retireRecord("rec-b", TOKEN_B, ninthKey);
        tasks.push(blockedSingle);
        await flush();
        assert.equal(h.retireCalls.length, 9, "reoccupied cap blocks another explicit single");
        assert.equal(pending.length, 9);
        assert.equal(await bounded(blockedSingle, "blocked single"), false);
        assertNoDeleteDispatches(h.calls);

        c.dispose();
        assert.equal(c.state.selectedRetire, null);
        const retireCallsAtDispose = h.retireCalls.length;
        const listCallsAtDispose = listCount();
        for (const entry of pending) entry.slot.resolve(ack(entry.args.id));
        const settled = await Promise.all(
          tasks.map((task) => bounded(task, "cap teardown", 750)),
        );
        assert.ok(settled.every((value) => value === false));
        await flush();
        assert.equal(h.retireCalls.length, retireCallsAtDispose);
        assert.equal(listCount(), listCallsAtDispose);
        assertNoDeleteDispatches(h.calls);
      } finally {
        c.dispose();
        for (const entry of pending) entry.slot.resolve(ack(entry.args.id));
        await Promise.allSettled(tasks.map((task) => bounded(task, "cap cleanup", 750)));
      }
    },
  );

  it("frees a retire IPC slot on synchronous invoke throw or promise rejection", async () => {
    for (const mode of ["sync-throw", "reject"]) {
      let special = true;
      const pending = [];
      const retireCalls = [];
      const invoke = (command, args) => {
        if (command === "connect_surge") {
          return Promise.resolve(rows.map((item) => ({ ...item })));
        }
        if (command === "disconnect_surge") return Promise.resolve();
        if (command === "list_downloads_snapshot") {
          return Promise.resolve({
            epoch: BACKEND_EPOCH,
            streamSeq: 0,
            items: rows.map((item) => ({ ...item })),
          });
        }
        if (command === "retire_from_queue_snapshot") {
          retireCalls.push({ args: { ...args } });
          if (special) {
            special = false;
            if (mode === "sync-throw") throw new Error("secret-sync");
            return Promise.reject(new Error("secret-reject"));
          }
          const slot = deferred();
          pending.push(slot);
          return slot.promise;
        }
        return Promise.resolve(null);
      };
      const c = new NativeQueueController(invoke, () => {}, 60_000);
      const tasks = [];
      try {
        await c.connect(TEST_ENDPOINT, TEST_TOKEN);
        await c.refresh();
        assert.equal(
          await c.retireRecord("rec-a", TOKEN_A, c.connectionEpoch()),
          false,
          mode,
        );
        for (let index = 0; index < 8; index += 1) {
          await c.connect(TEST_ENDPOINT, TEST_TOKEN);
          if (c.state.selectedRetire) assert.equal(c.dismissSelectedRetire(), true);
          await c.refresh();
          const key = c.connectionEpoch();
          tasks.push(c.retireSelected(captureTargets(rows, [rows[0]], key)));
          await flush();
        }
        assert.equal(pending.length, 8, `${mode} must free its slot`);
        assert.equal(retireCalls.length, 9, `${mode} must not retry the failed request`);
        await c.connect(TEST_ENDPOINT, TEST_TOKEN);
        if (c.state.selectedRetire) assert.equal(c.dismissSelectedRetire(), true);
        await c.refresh();
        assert.equal(
          await bounded(
            c.retireRecord("rec-a", TOKEN_A, c.connectionEpoch()),
            `${mode} saturated cap`,
          ),
          false,
        );
        assert.equal(pending.length, 8);
        assert.equal(retireCalls.length, 9);
      } finally {
        c.dispose();
        for (const slot of pending) slot.resolve(ack("rec-a"));
        await Promise.allSettled(tasks.map((task) => bounded(task, `${mode} cleanup`, 750)));
      }
    }
  });

  it("keeps slots held across reconnect and notice dismissal and rejects both actions pre-dispatch", async () => {
    const pending = [];
    const h = fixture(rows, (args) => {
      const slot = deferred();
      pending.push(slot);
      return slot.promise;
    });
    const c = h.controller;
    const tasks = [];
    const listCount = () =>
      h.calls.filter((call) => call.command === "list_downloads_snapshot").length;
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      await c.refresh();
      for (let index = 0; index < 8; index += 1) {
        await c.connect(TEST_ENDPOINT, TEST_TOKEN);
        if (c.state.selectedRetire) assert.equal(c.dismissSelectedRetire(), true);
        await c.refresh();
        const key = c.connectionEpoch();
        tasks.push(c.retireSelected(captureTargets(rows, [rows[0]], key)));
        await flush();
      }
      assert.equal(pending.length, 8);
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      assert.equal(c.state.selectedRetire?.previousConnection, true);
      assert.equal(c.dismissSelectedRetire(), true);
      assert.equal(c.state.selectedRetire, null);
      await c.refresh();
      const key = c.connectionEpoch();
      const callsBefore = h.retireCalls.length;
      const listsBefore = listCount();

      assert.equal(await bounded(c.retireRecord("rec-a", TOKEN_A, key), "single cap"), false);
      assert.equal(
        await bounded(c.retireSelected(captureTargets(rows, [rows[0]], key)), "selected cap"),
        false,
      );
      assert.equal(h.retireCalls.length, callsBefore, "both actions must fail before dispatch");
      assert.equal(pending.length, 8);
      assert.equal(c.state.selectedRetire, null);
      assert.equal(listCount(), listsBefore, "capacity failure must not refresh");
      const message = c.state.error;
      assert.equal(typeof message, "string");
      assert.match(message, /this request was not sent/i);
      assert.match(message, /nothing was retried automatically/i);
      assert.doesNotMatch(message, /nothing was removed|untouched|whole selection|entire selection/i);
      for (const secret of [TOKEN_A, "rec-a", TEST_ENDPOINT, TEST_TOKEN]) {
        assert.ok(!message.includes(secret), `capacity message leaked ${secret}`);
      }
      assertSanitizedSelectedRetire(c.state.selectedRetire, c.state.error);
    } finally {
      c.dispose();
      for (const slot of pending) slot.resolve(ack("rec-a"));
      await Promise.allSettled(tasks.map((task) => bounded(task, "held slot cleanup", 750)));
    }
  });

  it("rechecks capacity after a reentrant observer while preserving an acknowledged prefix", async () => {
    let c = null;
    let injected = false;
    const h = fixture(
      rows,
      (args) => ack(args.id),
      (state) => {
        if (!injected && state.selectedRetire?.results[1]?.status === "requesting") {
          injected = true;
          c.retireIpcOutstanding = 8;
        }
      },
    );
    c = h.controller;
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      await c.refresh();
      const listsBefore = h.calls.filter(
        (call) => call.command === "list_downloads_snapshot",
      ).length;
      const targets = captureTargets(rows, rows.slice(0, 2), c.connectionEpoch());
      assert.equal(
        await bounded(c.retireSelected(targets), "reentrant capacity recheck"),
        false,
      );
      assert.equal(injected, true);
      assert.deepEqual(h.retireCalls.map((call) => call.args.id), ["rec-a"]);
      assert.deepEqual(
        c.state.selectedRetire?.results.map((result) => result.status),
        ["acknowledged", "not-attempted"],
      );
      assert.equal(c.state.selectedRetire?.notice, undefined);
      assert.match(c.state.error ?? "", /this request was not sent/i);
      assert.match(c.state.error ?? "", /nothing was retried automatically/i);
      assert.doesNotMatch(c.state.error ?? "", /nothing was removed|untouched|whole selection|entire selection/i);
      assert.equal(
        h.calls.filter((call) => call.command === "list_downloads_snapshot").length,
        listsBefore,
        "capacity failure after a prefix acknowledgment must not refresh",
      );
      assertSanitizedSelectedRetire(c.state.selectedRetire, c.state.error);
      assertNoDeleteDispatches(h.calls);
    } finally {
      c.dispose();
    }
  });
});

describe("selected retirement pre-dispatch interleaving regressions", () => {
  // Synthetic regression fixtures: the one-shot synchronous observer reconnect
  // and the reconnect triggered synchronously inside a fake invoke are
  // deliberate test interleavings; this does not claim the real app currently
  // triggers them.

  it("treats a selected pre-dispatch observer reconnect as not attempted without uncertainty notice", { timeout: 5_000 }, async () => {
    let c = null;
    let reconnectTask = null;
    let reconnectArmed = false;
    const h = fixture(
      rows,
      (args) => {
        assert.fail("retire IPC must not be invoked after selected pre-dispatch reconnect");
      },
      (state) => {
        // Fake one-shot synchronous observer reconnect during the requesting emit.
        if (
          reconnectArmed &&
          reconnectTask === null &&
          state.selectedRetire?.results[0]?.status === "requesting"
        ) {
          reconnectTask = c.connect(TEST_ENDPOINT, TEST_TOKEN).then(() => c.refresh());
        }
      },
    );
    c = h.controller;
    let task = null;
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      await c.refresh();
      const targets = captureTargets(rows, rows.slice(0, 2), c.connectionEpoch());
      reconnectArmed = true;
      task = c.retireSelected(targets);
      assert.equal(await bounded(task, "selected pre-dispatch observer reconnect"), false);
      task = null;
      reconnectArmed = false;
      if (reconnectTask !== null) {
        await bounded(reconnectTask, "selected pre-dispatch observer reconnect completion");
      }
      assert.equal(h.retireCalls.length, 0, "unsent selected request must issue zero retire IPC");
      assert.equal(c.state.phase, "connected");
      assert.equal(c.state.selectedRetire?.previousConnection, true);
      assert.deepEqual(
        c.state.selectedRetire?.results.map((result) => result.status),
        ["not-attempted", "not-attempted"],
      );
      assert.equal(c.state.selectedRetire?.notice, undefined);
      assert.doesNotMatch(
        JSON.stringify({
          selectedRetire: c.state.selectedRetire ?? null,
          error: c.state.error,
        }),
        /unconfirmed|could not be confirmed|may have completed|may have been sent/i,
      );
      assertNoDeleteDispatches(h.calls);
    } finally {
      reconnectArmed = false;
      if (reconnectTask !== null) {
        try {
          await bounded(reconnectTask, "selected observer reconnect cleanup", 750);
        } catch {}
      }
      if (task !== null) {
        try {
          await bounded(task, "selected observer task cleanup", 750);
        } catch {}
      }
      c.dispose();
    }
  });

  it("treats a single pre-dispatch observer reconnect as unsent without retirement uncertainty notice", { timeout: 5_000 }, async () => {
    let c = null;
    let reconnectTask = null;
    let reconnectArmed = false;
    const h = fixture(
      rows,
      (args) => {
        assert.fail("retire IPC must not be invoked after single pre-dispatch reconnect");
      },
      (state) => {
        // Fake one-shot synchronous observer reconnect during the controlling emit.
        if (reconnectArmed && reconnectTask === null && state.controllingId === "rec-a") {
          reconnectTask = c.connect(TEST_ENDPOINT, TEST_TOKEN).then(() => c.refresh());
        }
      },
    );
    c = h.controller;
    let task = null;
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      await c.refresh();
      const key = c.connectionEpoch();
      reconnectArmed = true;
      task = c.retireRecord("rec-a", TOKEN_A, key);
      assert.equal(await bounded(task, "single pre-dispatch observer reconnect"), false);
      task = null;
      reconnectArmed = false;
      if (reconnectTask !== null) {
        await bounded(reconnectTask, "single pre-dispatch observer reconnect completion");
      }
      assert.equal(h.retireCalls.length, 0, "unsent single request must issue zero retire IPC");
      assert.equal(c.state.phase, "connected");
      assert.deepEqual(
        (c.state.bulkUncertainties ?? []).filter((notice) => notice.action === "retireRecord"),
        [],
        "unsent single retireRecord must not record previous-connection uncertainty",
      );
      assert.doesNotMatch(
        JSON.stringify({
          bulkUncertainties: c.state.bulkUncertainties ?? [],
          error: c.state.error,
        }),
        /record-only removal|could not be confirmed|may have completed|may have been sent/i,
      );
      assertNoDeleteDispatches(h.calls);
    } finally {
      reconnectArmed = false;
      if (reconnectTask !== null) {
        try {
          await bounded(reconnectTask, "single observer reconnect cleanup", 750);
        } catch {}
      }
      if (task !== null) {
        try {
          await bounded(task, "single observer task cleanup", 750);
        } catch {}
      }
      c.dispose();
    }
  });

  it("treats selected retirement as unconfirmed when reconnect happens synchronously inside an invoked IPC and never retries the tail", { timeout: 5_000 }, async () => {
    let c = null;
    let reconnectTask = null;
    let reconnectArmed = false;
    const pending = deferred();
    const h = fixture(rows, (args) => {
      // Fake synchronous invoke interleaving: reconnect only after the first
      // retire IPC has actually been invoked.
      if (reconnectArmed && reconnectTask === null) {
        reconnectTask = c.connect(TEST_ENDPOINT, TEST_TOKEN).then(() => c.refresh());
      }
      return args.id === "rec-a" ? pending.promise : ack(args.id);
    });
    c = h.controller;
    let task = null;
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      await c.refresh();
      const targets = captureTargets(rows, rows.slice(0, 2), c.connectionEpoch());
      reconnectArmed = true;
      task = c.retireSelected(targets);
      assert.equal(h.retireCalls.length, 1, "first retire IPC must be invoked before reconnect");
      assert.deepEqual(h.retireCalls.map((call) => call.args.id), ["rec-a"]);
      reconnectArmed = false;
      assert.ok(reconnectTask !== null, "fake invoke must trigger the one-shot reconnect");
      await bounded(reconnectTask, "selected in-invoke reconnect completion");
      assert.equal(c.state.selectedRetire?.previousConnection, true);
      assert.deepEqual(
        c.state.selectedRetire?.results.map((result) => result.status),
        ["unconfirmed", "not-attempted"],
      );
      assert.equal(typeof c.state.selectedRetire?.notice, "string");
      assert.match(
        c.state.selectedRetire.notice,
        /selected record removal could not be confirmed/i,
      );
      assert.match(c.state.selectedRetire.notice, /may have completed/i);
      pending.resolve(ack("rec-a"));
      assert.equal(await bounded(task, "selected invoked IPC settlement"), false);
      task = null;
      await flush();
      assert.equal(h.retireCalls.length, 1, "must not retry or send the unattempted tail");
      assert.deepEqual(h.retireCalls.map((call) => call.args.id), ["rec-a"]);
      assert.deepEqual(
        c.state.selectedRetire?.results.map((result) => result.status),
        ["unconfirmed", "not-attempted"],
      );
      assertNoDeleteDispatches(h.calls);
    } finally {
      reconnectArmed = false;
      pending.resolve(ack("rec-a"));
      if (reconnectTask !== null) {
        try {
          await bounded(reconnectTask, "selected invoke reconnect cleanup", 750);
        } catch {}
      }
      if (task !== null) {
        try {
          await bounded(task, "selected invoke task cleanup", 750);
        } catch {}
      }
      c.dispose();
    }
  });

  it("treats single retirement as unconfirmed when reconnect happens synchronously inside an invoked IPC without retrying", { timeout: 5_000 }, async () => {
    let c = null;
    let reconnectTask = null;
    let reconnectArmed = false;
    const pending = deferred();
    const h = fixture(rows, (args) => {
      // Fake synchronous invoke interleaving: reconnect only after the retire
      // IPC has actually been invoked.
      if (reconnectArmed && reconnectTask === null) {
        reconnectTask = c.connect(TEST_ENDPOINT, TEST_TOKEN).then(() => c.refresh());
      }
      return pending.promise;
    });
    c = h.controller;
    let task = null;
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      await c.refresh();
      const key = c.connectionEpoch();
      reconnectArmed = true;
      task = c.retireRecord("rec-a", TOKEN_A, key);
      assert.equal(h.retireCalls.length, 1, "retire IPC must be invoked before reconnect");
      assert.deepEqual(h.retireCalls.map((call) => call.args.id), ["rec-a"]);
      reconnectArmed = false;
      assert.ok(reconnectTask !== null, "fake invoke must trigger the one-shot reconnect");
      await bounded(reconnectTask, "single in-invoke reconnect completion");
      const retirementNotices = (c.state.bulkUncertainties ?? []).filter(
        (notice) => notice.action === "retireRecord",
      );
      assert.equal(retirementNotices.length, 1);
      assert.match(retirementNotices[0].message, /may have been sent and may have completed/i);
      pending.resolve(ack("rec-a"));
      assert.equal(await bounded(task, "single invoked IPC settlement"), false);
      task = null;
      await flush();
      assert.equal(h.retireCalls.length, 1, "must not retry the invoked single request");
      assert.deepEqual(h.retireCalls.map((call) => call.args.id), ["rec-a"]);
      assert.equal(
        (c.state.bulkUncertainties ?? []).filter(
          (notice) => notice.action === "retireRecord",
        ).length,
        1,
      );
      assertNoDeleteDispatches(h.calls);
    } finally {
      reconnectArmed = false;
      pending.resolve(ack("rec-a"));
      if (reconnectTask !== null) {
        try {
          await bounded(reconnectTask, "single invoke reconnect cleanup", 750);
        } catch {}
      }
      if (task !== null) {
        try {
          await bounded(task, "single invoke task cleanup", 750);
        } catch {}
      }
      c.dispose();
    }
  });
});
