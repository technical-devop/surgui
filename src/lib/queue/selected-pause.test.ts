// @ts-nocheck
import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { NativeQueueController } from "./native-controller.ts";
import { visibleCheckedIds } from "./queue.ts";
import { pruneSelectedGenerations, safeSelectedName, toggleSelectedGeneration, captureVisibleSelection, visibleRequestOrdinals } from "./selected-pause.ts";

const rows = ["a", "b", "hidden"].map((id) => ({ id, name: id, status: "active", bytesDone: 0, bytesTotal: 10, speedBps: 0, addedAt: 1 }));
const deferred = () => { let resolve, reject; const promise = new Promise((a, b) => { resolve = a; reject = b; }); return { promise, resolve, reject }; };
function fixture(pause) {
  const calls = [];
  let list = rows;
  const invoke = async (cmd, args) => {
    calls.push({ cmd, args });
    if (cmd === "connect_surge") return list;
    if (cmd === "disconnect_surge") return;
    if (cmd === "list_downloads_snapshot") return { epoch: 42, streamSeq: 0, items: list };
    if (cmd === "pause_from_queue_snapshot") return pause(args);
    return null;
  };
  const controller = new NativeQueueController(invoke, () => {}, 60000);
  return { controller, calls, setList: (value) => { list = value; } };
}
const ack = (id) => ({ acknowledged: true, action: "pause", id });
const targets = (...ids) => ids.map(id => ({ id, addedAt: 1 }));

describe("selected pause", () => {
  it("registers the narrow bridge command that delegates to the epoch-fenced helper", () => {
    const commands = readFileSync(new URL("../../../src-tauri/src/commands.rs", import.meta.url), "utf8");
    const registry = readFileSync(new URL("../../../src-tauri/src/lib.rs", import.meta.url), "utf8");
    assert.ok(registry.includes("commands::pause_from_queue_snapshot"));
    assert.ok(commands.includes("state.pause_from_queue_snapshot(snapshot_epoch, &id).await"));
  });
  it("sends visible checked rows sequentially, never hidden rows, and reconciles without optimistic pause", async () => {
    const first = deferred();
    const h = fixture(({ id }) => id === "a" ? first.promise : ack(id));
    const c = h.controller;
    try {
      await c.connect("http://127.0.0.1:9", "test-token");
      await c.refresh();
      const selected = targets(...visibleCheckedIds(new Set(["a", "b", "hidden"]), ["a", "b"]));
      const task = c.pauseSelected(selected);
      assert.deepEqual(h.calls.filter(x => x.cmd === "pause_from_queue_snapshot").map(x => x.args), [{ snapshotEpoch: 42, id: "a" }]);
      assert.equal(c.state.items[0].status, "active");
      first.resolve(ack("a"));
      await task;
      assert.deepEqual(h.calls.filter(x => x.cmd === "pause_from_queue_snapshot").map(x => x.args.id), ["a", "b"]);
      assert.deepEqual(c.state.selectedPause.results.map(x => x.status), ["acknowledged", "acknowledged"]);
      assert.equal(c.state.items[0].status, "active");
      h.setList(rows.map(r => ({ ...r, status: "paused" })));
      await c.refresh();
      assert.equal(c.state.items[0].status, "paused");
    } finally { c.dispose(); }
  });

  it("rejects overlap and stops after an ambiguous response", async () => {
    const first = deferred();
    const h = fixture(() => first.promise);
    const c = h.controller;
    try {
      await c.connect("http://127.0.0.1:9", "test-token"); await c.refresh();
      const task = c.pauseSelected(targets("a", "b"));
      await c.control("pause", "b"); await c.bulkControl("pauseAll");
      assert.equal(await c.pauseSelected(targets("b")), false);
      first.reject("network"); await task;
      assert.deepEqual(c.state.selectedPause.results.map(x => x.status), ["unconfirmed", "not-attempted"]);
      assert.equal(h.calls.filter(x => x.cmd === "pause_from_queue_snapshot").length, 1);
      assert.equal(h.calls.filter(x => x.cmd === "control_download" || x.cmd === "bulk_control").length, 0);
    } finally { c.dispose(); }
  });

  it("does not send the tail after a connection switch", async () => {
    const first = deferred(); const h = fixture(() => first.promise); const c = h.controller;
    try {
      await c.connect("http://127.0.0.1:9", "test-token"); await c.refresh();
      const task = c.pauseSelected(targets("a", "b")); await c.disconnect();
      first.resolve(ack("a")); await task;
      assert.equal(h.calls.filter(x => x.cmd === "pause_from_queue_snapshot").length, 1);
      assert.equal(c.state.selectedPause.previousConnection, true);
      assert.deepEqual(c.state.selectedPause.results.map(x => x.status), ["unconfirmed", "not-attempted"]);
    } finally { c.dispose(); }
  });

  it("does not proceed past a malformed acknowledgment", async () => {
    const h = fixture(() => ({ acknowledged: true, action: "pause", id: "wrong" }));
    const c = h.controller;
    try {
      await c.connect("http://127.0.0.1:9", "test-token"); await c.refresh();
      await c.pauseSelected(targets("a", "b"));
      assert.deepEqual(c.state.selectedPause.results.map(x => x.status), ["unconfirmed", "not-attempted"]);
      assert.equal(h.calls.filter(x => x.cmd === "pause_from_queue_snapshot").length, 1);
    } finally { c.dispose(); }
  });

  it("stops before a selected row that disappeared from a fresh list", async () => {
    const first = deferred(); const h = fixture(() => first.promise); const c = h.controller;
    try {
      await c.connect("http://127.0.0.1:9", "test-token"); await c.refresh();
      const task = c.pauseSelected(targets("a", "b"));
      h.setList(rows.filter(row => row.id !== "b")); await c.refresh();
      first.resolve(ack("a")); await task;
      assert.deepEqual(c.state.selectedPause.results.map(x => x.status), ["acknowledged", "not-attempted"]);
      assert.equal(h.calls.filter(x => x.cmd === "pause_from_queue_snapshot").length, 1);
    } finally { c.dispose(); }
  });

  it("invalidates a checked id when its observed generation changes", () => {
    const checked = toggleSelectedGeneration(new Map(), rows[0], true);
    assert.equal(checked.get("a"), 1);
    assert.equal(pruneSelectedGenerations(checked, [{ ...rows[0], addedAt: 2 }]).size, 0);
  });

  it("does not send to a same-id replacement observed before invocation", async () => {
    const h = fixture(({ id }) => ack(id)); const c = h.controller;
    try {
      await c.connect("http://127.0.0.1:9", "test-token"); await c.refresh();
      h.setList([{ ...rows[0], addedAt: 2 }, ...rows.slice(1)]); await c.refresh();
      assert.equal(await c.pauseSelected(targets("a")), false);
      assert.equal(h.calls.filter(x => x.cmd === "pause_from_queue_snapshot").length, 0);
    } finally { c.dispose(); }
  });

  it("stops before a same-id replacement observed while the first request is pending", async () => {
    const first = deferred(); const h = fixture(() => first.promise); const c = h.controller;
    try {
      await c.connect("http://127.0.0.1:9", "test-token"); await c.refresh();
      const task = c.pauseSelected(targets("a", "b"));
      h.setList([rows[0], { ...rows[1], addedAt: 2 }, rows[2]]); await c.refresh();
      first.resolve(ack("a")); await task;
      assert.deepEqual(h.calls.filter(x => x.cmd === "pause_from_queue_snapshot").map(x => x.args.id), ["a"]);
      assert.deepEqual(c.state.selectedPause.results.map(x => x.status), ["acknowledged", "not-attempted"]);
    } finally { c.dispose(); }
  });

  it("uses the frozen visible selection after the filter changes", async () => {
    const first = deferred(); const h = fixture(({ id }) => id === "a" ? first.promise : ack(id)); const c = h.controller;
    try {
      await c.connect("http://127.0.0.1:9", "test-token"); await c.refresh();
      let visible = [rows[0], rows[1]];
      const checked = new Map(rows.map(row => [row.id, row.addedAt]));
      const captured = captureVisibleSelection(checked, visible);
      const task = c.pauseSelected(captured);
      visible = [rows[2]];
      assert.deepEqual(captureVisibleSelection(checked, visible), targets("hidden"));
      first.resolve(ack("a")); await task;
      assert.deepEqual(h.calls.filter(x => x.cmd === "pause_from_queue_snapshot").map(x => x.args.id), ["a", "b"]);
    } finally { c.dispose(); }
  });

  it("fails closed on unreliable timestamps and bounds or redacts unsafe names", () => {
    assert.equal(captureVisibleSelection(new Map([["a", 0]]), [{ ...rows[0], addedAt: 0 }]).length, 0);
    assert.equal(safeSelectedName("https://example.test/private", "a"), "Download");
    assert.equal(safeSelectedName("private-id", "private-id"), "Download");
    assert.ok(safeSelectedName("x".repeat(200), "secret-id").length <= 80);
  });

  it("never dispatches for missing, fractional, string or clamped generations", async () => {
    for (const value of [undefined, 0, 1.5, "1", Number.MAX_SAFE_INTEGER]) {
      const h = fixture(({ id }) => ack(id)); const c = h.controller;
      try {
        h.setList([{ ...rows[0], addedAt: value }]);
        await c.connect("http://127.0.0.1:9", "test-token"); await c.refresh();
        assert.equal(await c.pauseSelected(targets("a")), false);
        assert.equal(h.calls.filter(x => x.cmd === "pause_from_queue_snapshot").length, 0);
      } finally { c.dispose(); }
    }
  });

  it("captures bounded safe display names for duplicate-name results before refresh", async () => {
    const first = deferred(); const h = fixture(({ id }) => id === "a" ? first.promise : ack(id)); const c = h.controller;
    try {
      h.setList(rows.map(row => ({ ...row, name: "file.iso" })));
      await c.connect("http://127.0.0.1:9", "test-token"); await c.refresh();
      const task = c.pauseSelected(targets("a", "b"));
      h.setList(rows.map(row => ({ ...row, name: "changed.iso" })));
      await c.refresh(); first.resolve(ack("a")); await task;
      assert.deepEqual(c.state.selectedPause.results.map(row => row.name), ["file·iso", "file·iso"]);
    } finally { c.dispose(); }
  });

  it("matches duplicate and redacted names by generation and stable request ordinal", () => {
    const results = [
      { id: "a", addedAt: 1, name: "Download", status: "acknowledged" },
      { id: "b", addedAt: 1, name: "Download", status: "unconfirmed" },
      { id: "hidden", addedAt: 1, name: "Download", status: "not-attempted" },
    ];
    const sameName = rows.slice(0, 2).map(row => ({ ...row, name: "same.iso", selectedPauseGenerationReliable: true }));
    assert.deepEqual([...visibleRequestOrdinals(results, sameName, sameName, false)], [["a", 1], ["b", 2]]);
    assert.deepEqual(results.map(r => r.status), ["acknowledged", "unconfirmed", "not-attempted"]);
    const duplicateNames = results.map(row => ({ ...row, name: "file·iso" }));
    assert.deepEqual([...visibleRequestOrdinals(duplicateNames, sameName, sameName, false)], [["a", 1], ["b", 2]]);
    const withThird = [...sameName, { ...rows[2], selectedPauseGenerationReliable: true }];
    assert.deepEqual([...visibleRequestOrdinals(results, withThird, [withThird[2]], false)], [["hidden", 3]]);
    assert.deepEqual([...visibleRequestOrdinals(results, sameName, [sameName[1]], false)], [["b", 2]]);
    const replacement = [{ ...sameName[0], addedAt: 2 }, sameName[1]];
    assert.deepEqual([...visibleRequestOrdinals(results, replacement, replacement, false)], [["b", 2]]);
    assert.equal(visibleRequestOrdinals(results, sameName, sameName, true).size, 0, "previous connection cannot attach to new rows");
    const unreliable = [{ ...sameName[0], selectedPauseGenerationReliable: false }];
    assert.equal(visibleRequestOrdinals(results, unreliable, unreliable, false).size, 0);
    assert.equal(visibleRequestOrdinals(results, [sameName[0], sameName[0]], [sameName[0]], false).size, 0, "even hidden duplicate ids are ambiguous");
  });

  it("disables selected pause for a legacy snapshot without a backend epoch", async () => {
    const calls = [];
    const c = new NativeQueueController(async (cmd) => {
      calls.push(cmd);
      if (cmd === "connect_surge" || cmd === "list_downloads_snapshot") return rows;
      return null;
    }, () => {}, 60000);
    try {
      await c.connect("http://127.0.0.1:9", "test-token"); await c.refresh();
      assert.equal(c.state.selectedPauseAvailable, false);
      assert.equal(await c.pauseSelected(targets("a")), false);
      assert.ok(!calls.includes("pause_from_queue_snapshot"));
    } finally { c.dispose(); }
  });
});
