import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { NativeQueueController, type NativeState } from "./native-controller.ts";

const ID = "01234567-89ab-4cde-8fab-0123456789ab";
const URL = "https://example.test/file?secret=synthetic";
const inconclusive = { advisory: true, status: "inconclusive" };
type Call = { command: string; args?: Record<string, unknown> };
type Handler = (command: string, args?: Record<string, unknown>) => unknown;

function setup(handler: Handler, options?: { admissionCleanupNow?: () => number; admissionCleanupTimeoutMs?: number }) {
  const calls: Call[] = [];
  const snapshots: NativeState[] = [];
  const invoke = async (command: string, args?: Record<string, unknown>): Promise<unknown> => {
    calls.push({ command, args });
    if (command === "list_downloads_snapshot") return { epoch: 1, streamSeq: 0, items: [] };
    if (command === "disconnect_surge") return undefined;
    return handler(command, args);
  };
  const controller = new NativeQueueController(invoke, (state) => snapshots.push(state), 60_000, undefined, options);
  controller.state.phase = "connected";
  controller.state.managed = true;
  return { controller, calls, snapshots };
}
const count = (calls: Call[], command: string) => calls.filter((call) => call.command === command).length;
function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((done) => { resolve = done; });
  return { promise, resolve };
}
async function waitFor(predicate: () => boolean) {
  for (let i = 0; i < 100; i++) {
    if (predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 1));
  }
  throw new Error("timed out waiting for condition");
}
function fixtureId(n: number): string {
  return `01234567-89ab-4cde-8fab-${n.toString(16).padStart(12, "0")}`;
}

describe("managed correlated admission", () => {
  it("does not submit when reservation fails or is malformed", async () => {
    for (const bad of [null, { id: ID.toUpperCase() }, new Error("unavailable")]) {
      const { controller: c, calls } = setup((command) => {
        if (command === "reserve_correlated_admission") {
          if (bad instanceof Error) throw bad;
          return bad;
        }
        throw new Error("unexpected command");
      });
      try {
        assert.equal(await c.add(URL), false);
        assert.equal(count(calls, "add_correlated_admission"), 0);
        assert.equal(count(calls, "add_download_with_options"), 0);
      } finally { c.dispose(); }
    }
  });

  it("sends once, captures queued acknowledgement, and releases", async () => {
    const { controller: c, calls, snapshots } = setup((command, args) => {
      if (command === "reserve_correlated_admission") return { id: ID };
      if (command === "add_correlated_admission") {
        assert.deepEqual(args, { url: URL, id: ID });
        return { status: "queued" };
      }
      if (command === "release_correlated_admission") return undefined;
      throw new Error("unexpected command");
    });
    try {
      const result = await c.addBatch(URL, false);
      assert.equal(result.results[0].status, "queued");
      assert.equal(count(calls, "reserve_correlated_admission"), 1);
      assert.equal(count(calls, "add_correlated_admission"), 1);
      assert.equal(count(calls, "release_correlated_admission"), 1);
      assert.deepEqual(c.admissionStatusHandles(), []);
      assert.deepEqual(await c.checkAdmissionStatus("missing"), inconclusive);
      assert.equal(count(calls, "check_correlated_admission"), 0);
      assert.ok(!JSON.stringify(snapshots).includes(ID));
      assert.ok(!JSON.stringify(snapshots).includes(URL));
    } finally { c.dispose(); }
  });

  for (const response of [new Error("lost"), { status: "queued", collision: {} }, { status: "collision", collision: {} }, { status: "admissionOutcomeUnknown" }, { status: "admissionCommittedNotScheduled" }, { status: "ambiguous" }]) {
    it(`retains an ambiguous submission: ${response instanceof Error ? "lost" : response.status}`, async () => {
      const { controller: c, calls, snapshots } = setup((command, args) => {
        if (command === "reserve_correlated_admission") return { id: ID };
        if (command === "add_correlated_admission") {
          if (response instanceof Error) throw response;
          return response;
        }
        if (command === "check_correlated_admission") {
          assert.deepEqual(args, { id: ID });
          return { advisory: true, status: "committed" };
        }
        throw new Error("unexpected command");
      });
      try {
        const result = await c.addBatch(URL, false);
        assert.equal(result.results[0].status, "ambiguous");
        const handles = c.admissionStatusHandles();
        assert.equal(handles.length, 1);
        assert.notEqual(handles[0], ID);
        assert.deepEqual(await c.checkAdmissionStatus(handles[0]), { advisory: true, status: "committed" });
        assert.equal(count(calls, "add_correlated_admission"), 1);
        assert.equal(count(calls, "release_correlated_admission"), 0);
        assert.ok(!JSON.stringify(snapshots).includes(ID));
        assert.ok(!JSON.stringify(snapshots).includes(URL));
      } finally { c.dispose(); }
    });
  }

  it("keeps distinct unresolved attempts and checks only their opaque handles", async () => {
    let sequence = 0;
    const { controller: c, calls } = setup((command) => {
      if (command === "reserve_correlated_admission") return { id: fixtureId(++sequence) };
      if (command === "add_correlated_admission") throw new Error("lost");
      if (command === "check_correlated_admission") return { advisory: true, status: "intent" };
      throw new Error("unexpected command");
    });
    try {
      assert.equal(await c.add(URL), false);
      assert.equal(await c.add("https://example.test/other"), false);
      const handles = c.admissionStatusHandles();
      assert.equal(handles.length, 2);
      assert.notEqual(handles[0], handles[1]);
      for (const handle of handles) assert.deepEqual(await c.checkAdmissionStatus(handle), { advisory: true, status: "intent" });
      assert.deepEqual(calls.filter((call) => call.command === "check_correlated_admission").map((call) => call.args?.id), [fixtureId(1), fixtureId(2)]);
      assert.deepEqual(await c.checkAdmissionStatus(fixtureId(1)), inconclusive);
      assert.equal(count(calls, "add_correlated_admission"), 2);
    } finally { c.dispose(); }
  });

  it("caps outstanding release IPC globally and fails closed", async () => {
    let sequence = 0;
    let now = 0;
    const never = deferred<unknown>();
    const { controller: c, calls } = setup((command) => {
      if (command === "reserve_correlated_admission") return { id: fixtureId(++sequence) };
      if (command === "add_correlated_admission") return { status: "duplicate" };
      if (command === "release_correlated_admission") {
        return never.promise;
      }
      throw new Error("unexpected command");
    }, { admissionCleanupNow: () => now, admissionCleanupTimeoutMs: 10 });
    try {
      assert.equal(await c.add(URL), true);
      let blocked = false;
      for (let i = 0; i < 8; i++) {
        now += 11;
        if (!(await c.add(URL))) { blocked = true; break; }
      }
      assert.equal(blocked, true);
      assert.deepEqual(c.admissionStatusHandles(), []);
      assert.deepEqual(await c.checkAdmissionStatus("admission-1"), inconclusive);
      assert.match(c.state.error ?? "", /restart the app to clear stuck local cleanup/i);
      const before = count(calls, "release_correlated_admission");
      for (let i = 0; i < 10; i++) { now += 11; assert.equal(await c.add(URL), false); }
      assert.equal(count(calls, "release_correlated_admission"), before);
      assert.equal(before, 8);
      assert.equal(count(calls, "check_correlated_admission"), 0);
      await c.disconnect();
      c.state.phase = "connected";
      c.state.managed = true;
      assert.equal(await c.add(URL), false);
      assert.match(c.state.error ?? "", /restart the app to clear stuck local cleanup/i);
      assert.equal(count(calls, "release_correlated_admission"), 8);
      const other = setup(() => { throw new Error("must not send"); });
      try {
        assert.equal(await other.controller.add("https://example.test/other"), false);
        assert.equal(count(other.calls, "reserve_correlated_admission"), 0);
        assert.match(other.controller.state.error ?? "", /restart the app to clear stuck local cleanup/i);
      } finally { other.controller.dispose(); }
    } finally { never.resolve(undefined); await Promise.resolve(); await Promise.resolve(); c.dispose(); }
  });

  it("retries a timed-out lost reply on a later add without retrying the download", async () => {
    let sequence = 0;
    let now = 0;
    let releases = 0;
    const lost = deferred<unknown>();
    const { controller: c, calls } = setup((command, args) => {
      if (command === "reserve_correlated_admission") return { id: fixtureId(++sequence) };
      if (command === "add_correlated_admission") return { status: "duplicate" };
      if (command === "release_correlated_admission") {
        if (args?.id === fixtureId(1) && ++releases === 1) return lost.promise;
        return undefined;
      }
      throw new Error("unexpected command");
    }, { admissionCleanupNow: () => now, admissionCleanupTimeoutMs: 10 });
    try {
      assert.equal(await c.add(URL), true);
      now = 11;
      assert.equal(await c.add("https://example.test/second"), true);
      assert.equal(releases, 2);
      assert.deepEqual(calls.filter((call) => call.command === "add_correlated_admission").map((call) => call.args?.id), [fixtureId(1), fixtureId(2)]);
      assert.deepEqual(c.admissionStatusHandles(), []);
    } finally { lost.resolve(undefined); await Promise.resolve(); await Promise.resolve(); c.dispose(); }
  });

  it("does not let a late old-epoch release affect a new ambiguous admission", async () => {
    let sequence = 0;
    const oldReply = deferred<unknown>();
    const { controller: c, calls } = setup((command, args) => {
      if (command === "reserve_correlated_admission") return { id: fixtureId(++sequence) };
      if (command === "add_correlated_admission") {
        if (args?.id === fixtureId(2)) throw new Error("lost add");
        return { status: "duplicate" };
      }
      if (command === "release_correlated_admission") return oldReply.promise;
      if (command === "check_correlated_admission") return { advisory: true, status: "intent" };
      throw new Error("unexpected command");
    });
    try {
      assert.equal(await c.add(URL), true);
      await c.disconnect();
      c.state.phase = "connected";
      c.state.managed = true;
      assert.equal(await c.add("https://example.test/second"), false);
      const handle = c.admissionStatusHandles()[0];
      oldReply.resolve(undefined);
      await Promise.resolve();
      await Promise.resolve();
      assert.deepEqual(c.admissionStatusHandles(), [handle]);
      assert.deepEqual(await c.checkAdmissionStatus(handle), { advisory: true, status: "intent" });
      assert.equal(count(calls, "release_correlated_admission"), 1);
    } finally { oldReply.resolve(undefined); await Promise.resolve(); c.dispose(); }
  });

  it("retries failed cleanup on a later add without resubmitting the earlier download", async () => {
    let sequence = 0;
    const releases = new Map<unknown, number>();
    const { controller: c, calls } = setup((command, args) => {
      if (command === "reserve_correlated_admission") return { id: fixtureId(++sequence) };
      if (command === "add_correlated_admission") return { status: "duplicate" };
      if (command === "release_correlated_admission") {
        const id = args?.id;
        const attempts = (releases.get(id) ?? 0) + 1;
        releases.set(id, attempts);
        if (id === fixtureId(1) && attempts === 1) throw new Error("release failed");
        return undefined;
      }
      throw new Error("unexpected command");
    });
    try {
      assert.equal(await c.add(URL), true);
      assert.equal(await c.add("https://example.test/second"), true);
      assert.equal(releases.get(fixtureId(1)), 2);
      assert.deepEqual(calls.filter((call) => call.command === "add_correlated_admission").map((call) => call.args?.id), [fixtureId(1), fixtureId(2)]);
      assert.deepEqual(c.admissionStatusHandles(), []);
      assert.equal(count(calls, "check_correlated_admission"), 0);
    } finally { c.dispose(); }
  });

  it("reclaims a full cleanup map with at most three retries per add", async () => {
    let sequence = 0;
    let releaseSucceeds = false;
    const { controller: c, calls } = setup((command) => {
      if (command === "reserve_correlated_admission") return { id: fixtureId(++sequence) };
      if (command === "add_correlated_admission") return { status: "duplicate" };
      if (command === "release_correlated_admission") {
        if (!releaseSucceeds) throw new Error("unavailable");
        return undefined;
      }
      throw new Error("unexpected command");
    });
    try {
      for (let i = 0; i < 32; i++) {
        const before = count(calls, "release_correlated_admission");
        assert.equal(await c.add(URL), true);
        assert.ok(count(calls, "release_correlated_admission") - before <= 4);
      }
      releaseSucceeds = true;
      const before = count(calls, "release_correlated_admission");
      assert.equal(await c.add("https://example.test/new"), true);
      assert.equal(count(calls, "release_correlated_admission") - before, 4);
      assert.equal(count(calls, "add_correlated_admission"), 33);
      assert.equal(count(calls, "reserve_correlated_admission"), 33);
    } finally { c.dispose(); }
  });

  it("drops old cleanup after a confirmed backend disconnect without releasing it again", async () => {
    let sequence = 0;
    const { controller: c, calls } = setup((command) => {
      if (command === "reserve_correlated_admission") return { id: fixtureId(++sequence) };
      if (command === "add_correlated_admission") return { status: "duplicate" };
      if (command === "release_correlated_admission") throw new Error("unavailable");
      throw new Error("unexpected command");
    });
    try {
      for (let i = 0; i < 32; i++) assert.equal(await c.add(URL), true);
      await c.disconnect();
      const before = count(calls, "release_correlated_admission");
      c.state.phase = "connected";
      c.state.managed = true;
      assert.equal(await c.add("https://example.test/new"), true);
      assert.equal(count(calls, "reserve_correlated_admission"), 33);
      assert.equal(count(calls, "release_correlated_admission"), before + 1);
    } finally { c.dispose(); }
  });

  it("does not accumulate frontend slots when reservations return no ID", async () => {
    let attempts = 0;
    const { controller: c, calls } = setup((command) => {
      if (command === "reserve_correlated_admission") {
        attempts += 1;
        if (attempts % 2 === 0) throw new Error("lost reservation");
        return { id: null };
      }
      throw new Error("unexpected command");
    });
    try {
      for (let i = 0; i < 40; i++) assert.equal(await c.add(URL), false);
      assert.equal(count(calls, "reserve_correlated_admission"), 40);
      assert.equal(count(calls, "add_correlated_admission"), 0);
      assert.equal(count(calls, "release_correlated_admission"), 0);
      assert.deepEqual(c.admissionStatusHandles(), []);
    } finally { c.dispose(); }
  });

  it("cleanup retries never release or remove an ambiguous binding", async () => {
    let sequence = 0;
    let firstCleanup = true;
    const { controller: c, calls } = setup((command, args) => {
      if (command === "reserve_correlated_admission") return { id: fixtureId(++sequence) };
      if (command === "add_correlated_admission") {
        if (args?.id === fixtureId(1)) throw new Error("unknown add");
        return { status: "duplicate" };
      }
      if (command === "release_correlated_admission") {
        if (args?.id === fixtureId(2) && firstCleanup) {
          firstCleanup = false;
          throw new Error("release failed");
        }
        return null;
      }
      if (command === "check_correlated_admission") return { advisory: true, status: "intent" };
      throw new Error("unexpected command");
    });
    try {
      assert.equal(await c.add(URL), false);
      const handle = c.admissionStatusHandles()[0];
      assert.equal(await c.add("https://example.test/second"), true);
      assert.equal(await c.add("https://example.test/third"), true);
      assert.deepEqual(c.admissionStatusHandles(), [handle]);
      assert.deepEqual(await c.checkAdmissionStatus(handle), { advisory: true, status: "intent" });
      assert.equal(calls.filter((call) => call.command === "release_correlated_admission" && call.args?.id === fixtureId(1)).length, 0);
      assert.equal(calls.filter((call) => call.command === "release_correlated_admission" && call.args?.id === fixtureId(2)).length, 2);
      assert.equal(count(calls, "add_correlated_admission"), 3);
    } finally { c.dispose(); }
  });

  it("returns inconclusive for malformed, failed and stale checks", async () => {
    let reply: unknown = { advisory: false, status: "committed" };
    const pending = deferred<unknown>();
    const { controller: c, calls } = setup((command) => {
      if (command === "reserve_correlated_admission") return { id: ID };
      if (command === "add_correlated_admission") throw new Error("lost");
      if (command === "check_correlated_admission") {
        if (reply instanceof Error) throw reply;
        return reply;
      }
      throw new Error("unexpected command");
    });
    try {
      await c.add(URL);
      const handle = c.admissionStatusHandles()[0];
      assert.deepEqual(await c.checkAdmissionStatus(handle), inconclusive);
      reply = new Error("offline");
      assert.deepEqual(await c.checkAdmissionStatus(handle), inconclusive);
      reply = pending.promise;
      const check = c.checkAdmissionStatus(handle);
      await c.disconnect();
      pending.resolve({ advisory: true, status: "committed" });
      assert.deepEqual(await check, inconclusive);
      c.state.phase = "connected";
      c.state.managed = true;
      assert.deepEqual(await c.checkAdmissionStatus(handle), inconclusive);
      assert.equal(count(calls, "check_correlated_admission"), 3);
    } finally { c.dispose(); }
  });

  it("does not check the initial id after a collision decision even when release fails", async () => {
    const { controller: c, calls } = setup((command) => {
      if (command === "reserve_correlated_admission") return { id: ID };
      if (command === "add_correlated_admission") return { status: "collision", collision: { handle: "synthetic-handle", filename: "file" } };
      if (command === "release_correlated_admission") throw new Error("lost");
      if (command === "resolve_download_collision") throw new Error("lost decision");
      throw new Error("unexpected command");
    });
    try {
      const batch = c.addBatch(URL, false);
      await waitFor(() => c.state.collision?.phase === "pending");
      assert.equal(c.resolveCollision("download_anyway"), true);
      const result = await batch;
      assert.equal(result.results[0].status, "ambiguous");
      assert.deepEqual(c.admissionStatusHandles(), []);
      assert.deepEqual(await c.checkAdmissionStatus("admission-1"), inconclusive);
      assert.equal(count(calls, "check_correlated_admission"), 0);
      assert.equal(count(calls, "resolve_download_collision"), 1);
    } finally { c.dispose(); }
  });

  it("fences late reservation and submission replies across reconnect", async () => {
    for (const delayed of ["reserve", "add"] as const) {
      const wait = deferred<unknown>();
      const { controller: c, calls } = setup((command) => {
        if (command === "reserve_correlated_admission") return delayed === "reserve" ? wait.promise : { id: ID };
        if (command === "add_correlated_admission") return wait.promise;
        if (command === "release_correlated_admission") return undefined;
        throw new Error("unexpected command");
      });
      try {
        const batch = c.addBatch(URL, false);
        await waitFor(() => count(calls, delayed === "reserve" ? "reserve_correlated_admission" : "add_correlated_admission") === 1);
        await c.disconnect();
        wait.resolve(delayed === "reserve" ? { id: ID } : { status: "queued" });
        await batch;
        const recovery = c.drainBatchRecoveries();
        assert.equal(recovery[0].results[0].status, "ambiguous");
        assert.equal(count(calls, "add_correlated_admission"), delayed === "reserve" ? 0 : 1);
        assert.equal(count(calls, "release_correlated_admission"), 0);
        assert.deepEqual(c.admissionStatusHandles(), []);
      } finally { c.dispose(); }
    }
  });

  it("does not retain late abandoned reservations after repeated resets", async () => {
    let pending = deferred<unknown>();
    let current = false;
    const { controller: c, calls } = setup((command) => {
      if (command === "reserve_correlated_admission") return current ? { id: ID } : pending.promise;
      if (command === "add_correlated_admission") return { status: "duplicate" };
      if (command === "release_correlated_admission") return undefined;
      throw new Error("unexpected command");
    });
    try {
      for (let i = 0; i < 40; i++) {
        pending = deferred<unknown>();
        const oldAdd = c.add(URL);
        await waitFor(() => count(calls, "reserve_correlated_admission") === i + 1);
        await c.disconnect();
        c.state.phase = "connected";
        c.state.managed = true;
        pending.resolve({ id: fixtureId(i + 1) });
        assert.equal(await oldAdd, false);
      }
      assert.equal(count(calls, "reserve_correlated_admission"), 40);
      assert.equal(count(calls, "add_correlated_admission"), 0);
      assert.equal(count(calls, "release_correlated_admission"), 0);
      assert.deepEqual(c.admissionStatusHandles(), []);
      current = true;
      assert.equal(await c.add("https://example.test/current"), true);
      assert.equal(count(calls, "reserve_correlated_admission"), 41);
      assert.equal(count(calls, "add_correlated_admission"), 1);
      assert.equal(count(calls, "release_correlated_admission"), 1);
    } finally { c.dispose(); }
  });

  it("leaves manual and managed hash-on routes unchanged", async () => {
    const { controller: c, calls } = setup((command) => {
      if (command === "add_download") return "duplicate";
      if (command === "add_download_with_options") return { status: "duplicate" };
      throw new Error("unexpected command");
    });
    try {
      c.state.managed = false;
      assert.equal(await c.add(URL), true);
      c.state.managed = true;
      assert.equal((await c.addBatch(URL, true)).results[0].status, "duplicate");
      assert.equal(count(calls, "add_download"), 1);
      assert.equal(count(calls, "add_download_with_options"), 1);
      assert.equal(count(calls, "reserve_correlated_admission"), 0);
    } finally { c.dispose(); }
  });
});
