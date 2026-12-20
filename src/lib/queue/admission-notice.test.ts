import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { NativeQueueController, type NativeState } from "./native-controller.ts";

const URL = "https://example.test/file.bin?secret=synthetic";
const invalidLine = "ftp://example.test/bad.bin?secret=bad-secret";
const inconclusive = { advisory: true, status: "inconclusive" } as const;
type Call = { command: string; args?: Record<string, unknown> };
type Handler = (command: string, args?: Record<string, unknown>) => unknown;

function fixtureId(n: number): string {
  return `01234567-89ab-4cde-8fab-${n.toString(16).padStart(12, "0")}`;
}

function setup(handler: Handler, options?: { admissionIpcTimeoutMs?: number }) {
  const calls: Call[] = [];
  const snapshots: NativeState[] = [];
  const invoke = async (command: string, args?: Record<string, unknown>): Promise<unknown> => {
    calls.push({ command, args });
    if (command === "list_downloads_snapshot") return { epoch: 1, streamSeq: 0, items: [] };
    if (command === "disconnect_surge") return undefined;
    return handler(command, args);
  };
  const controller = new NativeQueueController(
    invoke,
    (state) => snapshots.push(state),
    60_000,
    undefined,
    options,
  );
  controller.state.phase = "connected";
  controller.state.managed = true;
  return { controller, calls, snapshots };
}

const count = (calls: Call[], command: string) =>
  calls.filter((call) => call.command === command).length;

function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

async function waitFor(predicate: () => boolean): Promise<void> {
  for (let i = 0; i < 100; i++) {
    if (predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 1));
  }
  throw new Error("timed out waiting for condition");
}

describe("initial admission ambiguity notices", () => {
  it("retains a lost initial IPC reply as a safe notice with attempt and original batch index", async () => {
    let sequence = 0;
    const tail = "https://example.test/tail.bin?secret=tail-secret";
    const { controller: c, calls, snapshots } = setup((command) => {
      if (command === "reserve_correlated_admission") return { id: fixtureId(++sequence) };
      if (command === "add_correlated_admission") {
        throw new Error(`lost ${URL} ${fixtureId(1)} token-secret`);
      }
      throw new Error("unexpected command");
    });
    try {
      const result = await c.addBatch(`${invalidLine}\n${URL}\n${tail}`, false);
      assert.deepEqual(
        result.results.map((entry) => entry.status),
        ["invalid", "ambiguous", "unattempted"],
      );
      assert.deepEqual(result.recoverable, [invalidLine, tail]);
      assert.deepEqual(result.unconfirmed, [URL]);
      const notices = c.state.admissionNotices ?? [];
      assert.equal(notices.length, 1);
      assert.equal(notices[0].attempt, 1);
      assert.equal(notices[0].batchIndex, 1);
      assert.equal(notices[0].singleAdd, false);
      assert.equal(notices[0].available, true);
      assert.equal(notices[0].check, "idle");
      assert.equal(notices[0].error, null);
      assert.notEqual(notices[0].handle, fixtureId(1));
      assert.deepEqual(c.admissionStatusHandles(), [notices[0].handle]);
      assert.equal(count(calls, "add_correlated_admission"), 1);
      assert.equal(count(calls, "release_correlated_admission"), 0);
      assert.equal(count(calls, "check_correlated_admission"), 0);
      const stateJson = JSON.stringify(snapshots);
      assert.ok(!stateJson.includes(fixtureId(1)));
      assert.ok(!stateJson.includes(URL));
      assert.ok(!stateJson.includes("secret="));
      assert.ok(!stateJson.includes("token-secret"));
      assert.ok(!stateJson.includes("lost https://"));
    } finally {
      c.dispose();
    }
  });

  it("checks status once per click and displays intent, committed and inconclusive", async () => {
    let sequence = 0;
    let reply: unknown = { advisory: true, status: "committed" };
    const { controller: c, calls } = setup((command) => {
      if (command === "reserve_correlated_admission") return { id: fixtureId(++sequence) };
      if (command === "add_correlated_admission") throw new Error("lost");
      if (command === "check_correlated_admission") return reply;
      throw new Error("unexpected command");
    });
    try {
      assert.equal(await c.add(URL), false);
      assert.equal(c.state.admissionNotices![0].batchIndex, 0);
      assert.equal(c.state.admissionNotices![0].singleAdd, true);
      const handle = c.state.admissionNotices![0].handle;
      assert.deepEqual(await c.checkAdmissionStatus(handle), {
        advisory: true,
        status: "committed",
      });
      assert.equal(c.state.admissionNotices![0].check, "committed");

      reply = { advisory: true, status: "intent" };
      assert.deepEqual(await c.checkAdmissionStatus(handle), {
        advisory: true,
        status: "intent",
      });
      assert.equal(c.state.admissionNotices![0].check, "intent");

      reply = new Error(`raw ${URL} ${fixtureId(1)} token-secret`);
      assert.deepEqual(await c.checkAdmissionStatus(handle), inconclusive);
      assert.equal(c.state.admissionNotices![0].check, "inconclusive");

      reply = { advisory: true, status: "inconclusive" };
      assert.deepEqual(await c.checkAdmissionStatus(handle), inconclusive);
      assert.equal(c.state.admissionNotices![0].check, "inconclusive");

      const pending = deferred<unknown>();
      reply = pending.promise;
      const first = c.checkAdmissionStatus(handle);
      assert.equal(c.state.admissionNotices![0].check, "checking");
      assert.equal(c.state.admissionNotices![0].checking, true);
      assert.deepEqual(await c.checkAdmissionStatus(handle), inconclusive);
      assert.equal(count(calls, "check_correlated_admission"), 5);
      pending.resolve({ advisory: true, status: "committed" });
      assert.deepEqual(await first, { advisory: true, status: "committed" });
      assert.equal(c.state.admissionNotices![0].check, "committed");
      assert.equal(c.state.admissionNotices![0].checking, false);
      assert.equal(count(calls, "check_correlated_admission"), 5);
      const stateJson = JSON.stringify(c.state);
      assert.ok(!stateJson.includes(fixtureId(1)));
      assert.ok(!stateJson.includes(URL));
      assert.ok(!stateJson.includes("token-secret"));
    } finally {
      c.dispose();
    }
  });

  it("keeps distinct attempt numbers and original batch indices across batches and tails", async () => {
    let sequence = 0;
    const checkedIds: unknown[] = [];
    const tail = "https://example.test/tail.bin?secret=tail-secret";
    const second = "https://example.test/second.bin?secret=second-secret";
    const { controller: c, calls } = setup((command, args) => {
      if (command === "reserve_correlated_admission") return { id: fixtureId(++sequence) };
      if (command === "add_correlated_admission") throw new Error("lost");
      if (command === "check_correlated_admission") {
        checkedIds.push(args?.id);
        return { advisory: true, status: "intent" };
      }
      throw new Error("unexpected command");
    });
    try {
      const firstBatch = await c.addBatch(`${invalidLine}\n${URL}\n${tail}`, false);
      assert.deepEqual(
        firstBatch.results.map((entry) => entry.status),
        ["invalid", "ambiguous", "unattempted"],
      );
      assert.deepEqual(firstBatch.recoverable, [invalidLine, tail]);
      assert.deepEqual(firstBatch.unconfirmed, [URL]);
      const secondBatch = await c.addBatch(`${second}\n${URL}`, false);
      assert.equal(secondBatch.results[0].status, "ambiguous");
      assert.equal(secondBatch.results[1].status, "unattempted");
      const notices = c.state.admissionNotices ?? [];
      assert.deepEqual(
        notices.map((notice) => ({ attempt: notice.attempt, batchIndex: notice.batchIndex })),
        [
          { attempt: 1, batchIndex: 1 },
          { attempt: 2, batchIndex: 0 },
        ],
      );
      assert.notEqual(notices[0].handle, notices[1].handle);
      assert.deepEqual(await c.checkAdmissionStatus(notices[0].handle), {
        advisory: true,
        status: "intent",
      });
      assert.deepEqual(await c.checkAdmissionStatus(notices[1].handle), {
        advisory: true,
        status: "intent",
      });
      assert.deepEqual(checkedIds, [fixtureId(1), fixtureId(2)]);
      assert.equal(count(calls, "add_correlated_admission"), 2);
      assert.ok(!JSON.stringify(c.state).includes("secret="));
    } finally {
      c.dispose();
    }
  });

  it("keeps collision prompt and later decision ambiguity separate from initial admission notices", async () => {
    const admissionId = fixtureId(1);
    const { controller: c, calls } = setup((command) => {
      if (command === "reserve_correlated_admission") return { id: admissionId };
      if (command === "add_correlated_admission") {
        return {
          status: "collision",
          collision: { handle: "challenge-handle", filename: "file.iso" },
        };
      }
      if (command === "release_correlated_admission") throw new Error("release failed");
      if (command === "resolve_download_collision") throw new Error("decision lost");
      throw new Error("unexpected command");
    });
    try {
      const batch = c.addBatch(URL, false);
      await waitFor(() => c.state.collision?.phase === "pending");
      assert.deepEqual(c.state.admissionNotices ?? [], []);
      assert.equal(c.resolveCollision("download_anyway"), true);
      const result = await batch;
      assert.equal(result.results[0].status, "ambiguous");
      assert.deepEqual(c.state.admissionNotices ?? [], []);
      assert.deepEqual(c.admissionStatusHandles(), []);
      assert.deepEqual(await c.checkAdmissionStatus("admission-1"), inconclusive);
      assert.equal(count(calls, "check_correlated_admission"), 0);
      assert.equal(count(calls, "add_correlated_admission"), 1);
      assert.equal(count(calls, "resolve_download_collision"), 1);
      assert.ok(!JSON.stringify(c.state).includes(admissionId));
    } finally {
      c.dispose();
    }
  });

  it("retains the notice with a fixed error when dismiss fails or is unknown, and retries without resubmitting", async () => {
    let sequence = 0;
    let releaseCalls = 0;
    const { controller: c, calls } = setup((command) => {
      if (command === "reserve_correlated_admission") return { id: fixtureId(++sequence) };
      if (command === "add_correlated_admission") throw new Error(`lost ${URL}`);
      if (command === "release_correlated_admission") {
        releaseCalls += 1;
        if (releaseCalls === 1) throw new Error(`release failed ${fixtureId(1)} ${URL} token-secret`);
        if (releaseCalls === 2) return { ok: true };
        return undefined;
      }
      throw new Error("unexpected command");
    });
    try {
      await c.addBatch(URL, false);
      const handle = c.state.admissionNotices![0].handle;
      assert.equal(await c.dismissAdmission(handle), false);
      const failed = c.state.admissionNotices![0];
      assert.equal(failed.dismissing, false);
      assert.match(failed.error ?? "", /try Dismiss again/i);
      assert.ok(!failed.error!.includes("secret"));
      assert.ok(!failed.error!.includes(fixtureId(1)));
      assert.equal(count(calls, "add_correlated_admission"), 1);
      assert.equal(count(calls, "check_correlated_admission"), 0);

      assert.equal(await c.dismissAdmission(handle), false);
      const keptNotices = c.state.admissionNotices;
      assert.ok(keptNotices, "dismiss failure keeps the notice list");
      assert.equal(keptNotices.length, 1);
      assert.match(keptNotices[0].error ?? "", /try Dismiss again/i);
      assert.equal(releaseCalls, 2);

      assert.equal(await c.dismissAdmission(handle), true);
      assert.deepEqual(c.state.admissionNotices, []);
      assert.deepEqual(c.admissionStatusHandles(), []);
      assert.equal(releaseCalls, 3);
      assert.equal(count(calls, "add_correlated_admission"), 1);
      assert.equal(count(calls, "check_correlated_admission"), 0);
      const stateJson = JSON.stringify(c.state);
      assert.ok(!stateJson.includes(fixtureId(1)));
      assert.ok(!stateJson.includes(URL));
      assert.ok(!stateJson.includes("secret="));
      assert.ok(!stateJson.includes("token-secret"));
    } finally {
      c.dispose();
    }
  });

  it("marks status unavailable after reconnect and dismisses locally without contacting the replacement", async () => {
    let sequence = 0;
    const pendingCheck = deferred<unknown>();
    let releases = 0;
    const { controller: c, calls } = setup((command) => {
      if (command === "reserve_correlated_admission") return { id: fixtureId(++sequence) };
      if (command === "add_correlated_admission") throw new Error("lost");
      if (command === "check_correlated_admission") return pendingCheck.promise;
      if (command === "release_correlated_admission") {
        releases += 1;
        return undefined;
      }
      throw new Error("unexpected command");
    });
    try {
      await c.add(URL);
      const handle = c.state.admissionNotices![0].handle;
      const check = c.checkAdmissionStatus(handle);
      assert.equal(c.state.admissionNotices![0].check, "checking");
      await c.disconnect();
      assert.equal(c.state.admissionNotices![0].available, false);
      pendingCheck.resolve({ advisory: true, status: "committed" });
      assert.deepEqual(await check, inconclusive);
      assert.equal(c.state.admissionNotices![0].available, false);
      assert.equal(c.state.admissionNotices![0].check, "idle");
      const checkCount = count(calls, "check_correlated_admission");
      assert.deepEqual(await c.checkAdmissionStatus(handle), inconclusive);
      assert.equal(count(calls, "check_correlated_admission"), checkCount);
      assert.equal(await c.dismissAdmission(handle), true);
      assert.deepEqual(c.state.admissionNotices, []);
      assert.deepEqual(c.admissionStatusHandles(), []);
      assert.equal(releases, 0);
      assert.equal(count(calls, "release_correlated_admission"), 0);
    } finally {
      c.dispose();
    }
  });

  it("fences a dismiss reply across reconnect and keeps the notice for a local retry", async () => {
    let sequence = 0;
    const pendingRelease = deferred<unknown>();
    const { controller: c, calls } = setup((command) => {
      if (command === "reserve_correlated_admission") return { id: fixtureId(++sequence) };
      if (command === "add_correlated_admission") throw new Error("lost");
      if (command === "release_correlated_admission") return pendingRelease.promise;
      throw new Error("unexpected command");
    });
    try {
      await c.addBatch(URL, false);
      const handle = c.state.admissionNotices![0].handle;
      const dismissing = c.dismissAdmission(handle);
      assert.equal(count(calls, "release_correlated_admission"), 1);
      await c.disconnect();
      pendingRelease.resolve(undefined);
      assert.equal(await dismissing, false);
      const noticesAfterReconnect = c.state.admissionNotices;
      assert.ok(noticesAfterReconnect, "reconnect keeps the unavailable notice");
      const notice = noticesAfterReconnect[0];
      assert.equal(notice.available, false);
      assert.equal(notice.dismissing, false);
      assert.match(notice.error ?? "", /dismiss again/i);
      assert.equal(count(calls, "release_correlated_admission"), 1);
      assert.equal(await c.dismissAdmission(handle), true);
      assert.deepEqual(c.state.admissionNotices, []);
      assert.equal(count(calls, "release_correlated_admission"), 1);
    } finally {
      pendingRelease.resolve(undefined);
      c.dispose();
    }
  });

  it("bounds notices at capacity and frees a slot after a confirmed dismiss", async () => {
    let sequence = 0;
    const { controller: c, calls } = setup((command) => {
      if (command === "reserve_correlated_admission") return { id: fixtureId(++sequence) };
      if (command === "add_correlated_admission") throw new Error("lost");
      if (command === "release_correlated_admission") return undefined;
      throw new Error("unexpected command");
    });
    try {
      for (let index = 0; index < 32; index++) {
        assert.equal(await c.add(`https://example.test/entry-${index}`), false);
      }
      const notices = c.state.admissionNotices ?? [];
      assert.equal(notices.length, 32);
      notices.forEach((notice, index) => {
        assert.equal(notice.attempt, index + 1);
        assert.equal(notice.batchIndex, 0);
      });
      const reserves = count(calls, "reserve_correlated_admission");
      assert.equal(await c.add("https://example.test/overflow"), false);
      assert.equal(count(calls, "reserve_correlated_admission"), reserves);
      assert.match(c.state.error ?? "", /Could not add download/i);
      assert.equal(await c.dismissAdmission(notices[0].handle), true);
      assert.equal(c.state.admissionNotices?.length, 31);
      assert.equal(await c.add("https://example.test/freed"), false);
      assert.equal(c.state.admissionNotices?.length, 32);
      assert.equal(c.state.admissionNotices?.[31].attempt, 33);
      assert.equal(count(calls, "add_correlated_admission"), 33);
    } finally {
      c.dispose();
    }
  });

  it("keeps dismiss closed with a fixed error when cleanup capacity is full", async () => {
    let sequence = 0;
    let blockReleases = true;
    const blockers: Array<() => void> = [];
    const { controller: c, calls } = setup((command, args) => {
      if (command === "reserve_correlated_admission") return { id: fixtureId(++sequence) };
      if (command === "add_correlated_admission") {
        if (args?.id === fixtureId(1)) throw new Error("lost");
        return { status: "duplicate" };
      }
      if (command === "release_correlated_admission") {
        if (!blockReleases) return undefined;
        return new Promise<unknown>((resolve) => blockers.push(() => resolve(undefined)));
      }
      throw new Error("unexpected command");
    });
    try {
      await c.add("https://example.test/ambiguous");
      const handle = c.state.admissionNotices![0].handle;
      for (let index = 0; index < 8; index++) {
        assert.equal(await c.add(`https://example.test/duplicate-${index}`), true);
      }
      assert.equal(blockers.length, 8);
      const releases = count(calls, "release_correlated_admission");
      assert.equal(await c.dismissAdmission(handle), false);
      assert.equal(count(calls, "release_correlated_admission"), releases);
      assert.match(c.state.admissionNotices![0].error ?? "", /cleanup is busy/i);
      blockReleases = false;
      blockers.splice(0).forEach((resolve) => resolve());
      await new Promise((resolve) => setTimeout(resolve, 0));
      assert.equal(await c.dismissAdmission(handle), true);
      assert.deepEqual(c.state.admissionNotices, []);
    } finally {
      blockers.splice(0).forEach((resolve) => resolve());
      c.dispose();
    }
  });

  it("leaves managed hash-on and manual routes without admission notices", async () => {
    const { controller: c, calls } = setup((command) => {
      if (command === "add_download_with_options") return { status: "duplicate" };
      if (command === "add_download") return "duplicate";
      throw new Error("unexpected command");
    });
    try {
      assert.equal((await c.addBatch(URL, true)).results[0].status, "duplicate");
      assert.equal(count(calls, "reserve_correlated_admission"), 0);
      assert.equal(count(calls, "release_correlated_admission"), 0);
      assert.deepEqual(c.state.admissionNotices ?? [], []);
      c.state.managed = false;
      assert.equal(await c.add(URL), true);
      assert.equal(count(calls, "add_download"), 1);
      assert.equal(count(calls, "add_correlated_admission"), 0);
      assert.equal(count(calls, "check_correlated_admission"), 0);
      assert.deepEqual(c.state.admissionNotices ?? [], []);
    } finally {
      c.dispose();
    }
  });

  it("times out a hung status check as inconclusive and ignores its late success", async () => {
    let sequence = 0;
    const pendingCheck = deferred<unknown>();
    const { controller: c, calls } = setup((command) => {
      if (command === "reserve_correlated_admission") return { id: fixtureId(++sequence) };
      if (command === "add_correlated_admission") throw new Error("lost");
      if (command === "check_correlated_admission") return pendingCheck.promise;
      throw new Error("unexpected command");
    }, { admissionIpcTimeoutMs: 5 });
    try {
      await c.addBatch(URL, false);
      const handle = c.state.admissionNotices![0].handle;
      assert.deepEqual(await c.checkAdmissionStatus(handle), inconclusive);
      assert.equal(c.state.admissionNotices![0].check, "inconclusive");
      assert.equal(c.state.admissionNotices![0].checking, false);
      assert.equal(count(calls, "check_correlated_admission"), 1);
      assert.equal(count(calls, "add_correlated_admission"), 1);
      assert.equal(count(calls, "release_correlated_admission"), 0);

      pendingCheck.resolve({ advisory: true, status: "committed" });
      await new Promise((resolve) => setTimeout(resolve, 0));
      assert.equal(c.state.admissionNotices![0].check, "inconclusive");
      assert.equal(c.state.admissionNotices![0].checking, false);
      assert.equal(c.state.admissionNotices?.length, 1);
      assert.equal(count(calls, "check_correlated_admission"), 1);
      assert.equal(count(calls, "add_correlated_admission"), 1);
      assert.equal(count(calls, "release_correlated_admission"), 0);
    } finally {
      pendingCheck.resolve(undefined);
      c.dispose();
    }
  });

  it("allows a retry after a check timeout and fences the older late reply", async () => {
    let sequence = 0;
    const checks: Array<ReturnType<typeof deferred<unknown>>> = [];
    const { controller: c, calls } = setup((command) => {
      if (command === "reserve_correlated_admission") return { id: fixtureId(++sequence) };
      if (command === "add_correlated_admission") throw new Error("lost");
      if (command === "check_correlated_admission") {
        const pending = deferred<unknown>();
        checks.push(pending);
        return pending.promise;
      }
      throw new Error("unexpected command");
    }, { admissionIpcTimeoutMs: 5 });
    try {
      await c.addBatch(URL, false);
      const handle = c.state.admissionNotices![0].handle;
      assert.deepEqual(await c.checkAdmissionStatus(handle), inconclusive);
      assert.equal(checks.length, 1);
      assert.equal(c.state.admissionNotices![0].check, "inconclusive");

      const retry = c.checkAdmissionStatus(handle);
      assert.equal(c.state.admissionNotices![0].check, "checking");
      assert.equal(checks.length, 2);
      checks[1].resolve({ advisory: true, status: "committed" });
      assert.deepEqual(await retry, { advisory: true, status: "committed" });
      assert.equal(c.state.admissionNotices![0].check, "committed");

      checks[0].resolve({ advisory: true, status: "intent" });
      await new Promise((resolve) => setTimeout(resolve, 0));
      assert.equal(c.state.admissionNotices![0].check, "committed");
      assert.equal(c.state.admissionNotices![0].checking, false);
      assert.equal(c.state.admissionNotices!.length, 1);
      assert.equal(count(calls, "check_correlated_admission"), 2);
      assert.equal(count(calls, "add_correlated_admission"), 1);
      assert.equal(count(calls, "release_correlated_admission"), 0);
    } finally {
      for (const pending of checks) pending.resolve(undefined);
      c.dispose();
    }
  });

  it("bounds hung status-check IPC across repeated retries and reopens after settlement", async () => {
    let sequence = 0;
    const checks: Array<ReturnType<typeof deferred<unknown>>> = [];
    const { controller: c, calls } = setup((command) => {
      if (command === "reserve_correlated_admission") return { id: fixtureId(++sequence) };
      if (command === "add_correlated_admission") throw new Error("lost");
      if (command === "check_correlated_admission") {
        const pending = deferred<unknown>();
        checks.push(pending);
        return pending.promise;
      }
      throw new Error("unexpected command");
    }, { admissionIpcTimeoutMs: 4 });
    try {
      await c.addBatch(URL, false);
      const handle = c.state.admissionNotices![0].handle;
      for (let i = 0; i < 10; i++) {
        assert.deepEqual(await c.checkAdmissionStatus(handle), inconclusive);
      }
      assert.equal(count(calls, "check_correlated_admission"), 8);
      assert.equal(checks.length, 8);
      assert.equal(c.state.admissionNotices![0].check, "inconclusive");
      assert.equal(c.state.admissionNotices![0].checking, false);
      assert.equal(count(calls, "add_correlated_admission"), 1);
      assert.equal(count(calls, "release_correlated_admission"), 0);

      for (const pending of checks) pending.resolve({ advisory: true, status: "committed" });
      await new Promise((resolve) => setTimeout(resolve, 0));
      assert.equal(c.state.admissionNotices![0].check, "inconclusive");

      const retry = c.checkAdmissionStatus(handle);
      assert.equal(count(calls, "check_correlated_admission"), 9);
      assert.equal(checks.length, 9);
      checks[8].resolve({ advisory: true, status: "intent" });
      assert.deepEqual(await retry, { advisory: true, status: "intent" });
      assert.equal(c.state.admissionNotices![0].check, "intent");
    } finally {
      for (const pending of checks) pending.resolve(undefined);
      c.dispose();
    }
  });

  it("does not let a timed-out check or late reply cross a reconnect", async () => {
    let sequence = 0;
    const pendingCheck = deferred<unknown>();
    const { controller: c, calls } = setup((command) => {
      if (command === "reserve_correlated_admission") return { id: fixtureId(++sequence) };
      if (command === "add_correlated_admission") throw new Error("lost");
      if (command === "check_correlated_admission") return pendingCheck.promise;
      if (command === "release_correlated_admission") throw new Error("must not release");
      throw new Error("unexpected command");
    }, { admissionIpcTimeoutMs: 5 });
    try {
      await c.add(URL);
      const handle = c.state.admissionNotices![0].handle;
      const check = c.checkAdmissionStatus(handle);
      assert.equal(c.state.admissionNotices![0].check, "checking");
      await c.disconnect();
      assert.equal(c.state.admissionNotices![0].available, false);
      assert.deepEqual(await check, inconclusive);
      assert.equal(c.state.admissionNotices![0].check, "idle");
      assert.equal(c.state.admissionNotices![0].available, false);

      pendingCheck.resolve({ advisory: true, status: "committed" });
      await new Promise((resolve) => setTimeout(resolve, 0));
      assert.equal(c.state.admissionNotices![0].check, "idle");
      assert.equal(c.state.admissionNotices![0].available, false);
      assert.equal(await c.dismissAdmission(handle), true);
      assert.deepEqual(c.state.admissionNotices, []);
      assert.equal(count(calls, "release_correlated_admission"), 0);
      assert.equal(count(calls, "check_correlated_admission"), 1);
      assert.equal(count(calls, "add_correlated_admission"), 1);
    } finally {
      pendingCheck.resolve(undefined);
      c.dispose();
    }
  });

  it("times out hung dismiss with a restart-needed notice and ignores late success", async () => {
    let sequence = 0;
    const releases: Array<ReturnType<typeof deferred<unknown>>> = [];
    const { controller: c, calls } = setup((command) => {
      if (command === "reserve_correlated_admission") return { id: fixtureId(++sequence) };
      if (command === "add_correlated_admission") throw new Error("lost");
      if (command === "release_correlated_admission") {
        const pending = deferred<unknown>();
        releases.push(pending);
        return pending.promise;
      }
      throw new Error("unexpected command");
    }, { admissionIpcTimeoutMs: 5 });
    try {
      await c.addBatch(URL, false);
      const handle = c.state.admissionNotices![0].handle;
      assert.equal(await c.dismissAdmission(handle), false);
      assert.equal(releases.length, 1);
      assert.equal(c.state.admissionNotices?.length, 1);
      assert.equal(c.state.admissionNotices![0].dismissing, false);
      assert.match(c.state.admissionNotices![0].error ?? "", /Restart the app if Dismiss stays unavailable/i);
      assert.equal(count(calls, "release_correlated_admission"), 1);
      assert.equal(count(calls, "add_correlated_admission"), 1);

      releases[0].resolve(undefined);
      await new Promise((resolve) => setTimeout(resolve, 0));
      assert.equal(c.state.admissionNotices?.length, 1);
      assert.equal(c.state.admissionNotices![0].dismissing, false);
      assert.match(c.state.admissionNotices![0].error ?? "", /Restart the app if Dismiss stays unavailable/i);
      assert.equal(count(calls, "release_correlated_admission"), 1);
      assert.equal(count(calls, "add_correlated_admission"), 1);
      assert.equal(count(calls, "check_correlated_admission"), 0);
    } finally {
      for (const pending of releases) pending.resolve(undefined);
      c.dispose();
    }
  });

  it("bounds hung dismiss IPC across retries and succeeds only after a later confirmation", async () => {
    let sequence = 0;
    let allowSuccess = false;
    const releases: Array<ReturnType<typeof deferred<unknown>>> = [];
    const { controller: c, calls } = setup((command) => {
      if (command === "reserve_correlated_admission") return { id: fixtureId(++sequence) };
      if (command === "add_correlated_admission") throw new Error("lost");
      if (command === "release_correlated_admission") {
        if (allowSuccess) return undefined;
        const pending = deferred<unknown>();
        releases.push(pending);
        return pending.promise;
      }
      throw new Error("unexpected command");
    }, { admissionIpcTimeoutMs: 4 });
    try {
      await c.addBatch(URL, false);
      const handle = c.state.admissionNotices![0].handle;
      for (let i = 0; i < 8; i++) {
        assert.equal(await c.dismissAdmission(handle), false);
      }
      assert.equal(count(calls, "release_correlated_admission"), 8);
      assert.equal(releases.length, 8);
      assert.equal(await c.dismissAdmission(handle), false);
      assert.equal(count(calls, "release_correlated_admission"), 8);
      assert.match(c.state.admissionNotices![0].error ?? "", /cleanup is busy/i);
      assert.equal(c.state.admissionNotices?.length, 1);

      for (const pending of releases) pending.resolve(undefined);
      await new Promise((resolve) => setTimeout(resolve, 0));
      assert.equal(c.state.admissionNotices?.length, 1);
      assert.equal(count(calls, "release_correlated_admission"), 8);

      allowSuccess = true;
      assert.equal(await c.dismissAdmission(handle), true);
      assert.deepEqual(c.state.admissionNotices, []);
      assert.equal(count(calls, "release_correlated_admission"), 9);
      assert.equal(count(calls, "add_correlated_admission"), 1);
      assert.equal(count(calls, "check_correlated_admission"), 0);
    } finally {
      for (const pending of releases) pending.resolve(undefined);
      c.dispose();
    }
  });

  it("marks a committed notice inconclusive and emits when checks are saturated", async () => {
    let sequence = 0;
    const pending: Array<ReturnType<typeof deferred<unknown>>> = [];
    const committed = new Map<unknown, unknown>();
    const { controller: c, calls, snapshots } = setup((command, args) => {
      if (command === "reserve_correlated_admission") return { id: fixtureId(++sequence) };
      if (command === "add_correlated_admission") throw new Error("lost");
      if (command === "check_correlated_admission") {
        const id = args?.id;
        if (committed.has(id)) return committed.get(id);
        const wait = deferred<unknown>();
        pending.push(wait);
        return wait.promise;
      }
      throw new Error("unexpected command");
    });
    try {
      for (let index = 0; index < 9; index++) {
        assert.equal(await c.add(`https://example.test/saturated-${index}`), false);
      }
      const notices = c.state.admissionNotices;
      assert.ok(notices, "notices exist before saturation");
      const committedHandle = notices[0].handle;
      committed.set(fixtureId(1), { advisory: true, status: "committed" });
      assert.deepEqual(await c.checkAdmissionStatus(committedHandle), {
        advisory: true,
        status: "committed",
      });
      assert.equal(c.state.admissionNotices?.[0].check, "committed");

      const checksBefore = count(calls, "check_correlated_admission");
      const pendingChecks = notices.slice(1).map((notice) => c.checkAdmissionStatus(notice.handle));
      assert.equal(count(calls, "check_correlated_admission"), checksBefore + 8);
      assert.equal(pending.length, 8);

      const snapshotsBefore = snapshots.length;
      assert.deepEqual(await c.checkAdmissionStatus(committedHandle), inconclusive);
      assert.equal(count(calls, "check_correlated_admission"), checksBefore + 8);
      assert.equal(c.state.admissionNotices?.[0].check, "inconclusive");
      assert.ok(snapshots.length > snapshotsBefore);
      assert.equal(
        snapshots[snapshots.length - 1].admissionNotices?.[0]?.check,
        "inconclusive",
      );

      for (const wait of pending) wait.resolve({ advisory: true, status: "inconclusive" });
      await Promise.all(pendingChecks);
    } finally {
      for (const wait of pending) wait.resolve(undefined);
      c.dispose();
    }
  });

  it("surfaces a dispatched add that never settled after reconnect and dismisses it locally", async () => {
    const pendingAdd = deferred<unknown>();
    const { controller: c, calls, snapshots } = setup((command) => {
      if (command === "reserve_correlated_admission") return { id: fixtureId(1) };
      if (command === "add_correlated_admission") return pendingAdd.promise;
      if (command === "release_correlated_admission") {
        throw new Error("replacement connection must not receive release");
      }
      throw new Error("unexpected command");
    });
    try {
      const pendingResult = c.add(URL);
      await waitFor(() => count(calls, "add_correlated_admission") === 1);
      assert.deepEqual(c.state.admissionNotices ?? [], []);
      assert.equal(c.state.adding, true);

      await c.disconnect();
      const notices = c.state.admissionNotices;
      assert.ok(notices, "notice becomes visible after reconnect");
      assert.equal(notices.length, 1);
      assert.equal(notices[0].available, false);
      assert.equal(notices[0].check, "idle");
      assert.equal(await c.dismissAdmission(notices[0].handle), true);
      assert.deepEqual(c.state.admissionNotices, []);
      assert.equal(count(calls, "release_correlated_admission"), 0);

      const addsBeforeSettle = count(calls, "add_correlated_admission");
      const snapshotsBeforeSettle = snapshots.length;
      pendingAdd.resolve({ status: "queued" });
      assert.equal(await pendingResult, false);
      await new Promise((resolve) => setTimeout(resolve, 0));
      assert.deepEqual(c.state.admissionNotices, []);
      assert.equal(count(calls, "add_correlated_admission"), addsBeforeSettle);
      assert.equal(count(calls, "release_correlated_admission"), 0);
      assert.ok(
        snapshots
          .slice(snapshotsBeforeSettle)
          .every((state) => (state.admissionNotices ?? []).length === 0),
      );
    } finally {
      pendingAdd.resolve(undefined);
      c.dispose();
    }
  });

  it("drops a reserved but undispatched attempt on reconnect and frees its slot", async () => {
    let reserveCalls = 0;
    const pendingReserve = deferred<unknown>();
    const { controller: c, calls } = setup((command, args) => {
      if (command === "reserve_correlated_admission") {
        reserveCalls += 1;
        if (reserveCalls === 32) return pendingReserve.promise;
        return { id: fixtureId(reserveCalls) };
      }
      if (command === "add_correlated_admission") {
        if (args?.id === fixtureId(33)) return { status: "queued" };
        throw new Error("lost");
      }
      if (command === "release_correlated_admission") return undefined;
      throw new Error("unexpected command");
    });
    try {
      for (let index = 0; index < 31; index++) {
        assert.equal(await c.add(`https://example.test/reserved-${index}`), false);
      }
      const pendingAdd = c.add(URL);
      await waitFor(() => reserveCalls === 32);
      assert.equal(c.state.admissionNotices?.length, 31);
      assert.equal(count(calls, "add_correlated_admission"), 31);

      await c.disconnect();
      assert.equal(c.state.admissionNotices?.length, 31);
      pendingReserve.resolve({ id: fixtureId(32) });
      assert.equal(await pendingAdd, false);
      assert.equal(count(calls, "add_correlated_admission"), 31);
      assert.equal(c.state.admissionNotices?.length, 31);

      c.state.phase = "connected";
      c.state.managed = true;
      assert.equal(await c.add("https://example.test/after-reconnect"), true);
      assert.equal(reserveCalls, 33);
      assert.equal(count(calls, "add_correlated_admission"), 32);
      assert.equal(c.state.admissionNotices?.length, 31);
    } finally {
      pendingReserve.resolve(undefined);
      c.dispose();
    }
  });

  it("rechecks epoch and binding after the synchronous checking emit before dispatch", async () => {
    let sequence = 0;
    let triggered = false;
    const calls: Call[] = [];
    const snapshots: NativeState[] = [];
    const invoke = async (command: string, args?: Record<string, unknown>): Promise<unknown> => {
      calls.push({ command, args });
      if (command === "list_downloads_snapshot") return { epoch: 1, streamSeq: 0, items: [] };
      if (command === "disconnect_surge") return undefined;
      if (command === "reserve_correlated_admission") return { id: fixtureId(++sequence) };
      if (command === "add_correlated_admission") throw new Error("lost");
      if (command === "check_correlated_admission") return { advisory: true, status: "committed" };
      throw new Error("unexpected command");
    };
    const controller = new NativeQueueController(
      invoke,
      (state) => {
        snapshots.push(state);
        if (!triggered && state.admissionNotices?.[0]?.check === "checking") {
          triggered = true;
          void controller.disconnect();
        }
      },
      60_000,
    );
    controller.state.phase = "connected";
    controller.state.managed = true;
    try {
      await controller.add(URL);
      const handle = controller.state.admissionNotices![0].handle;
      assert.deepEqual(await controller.checkAdmissionStatus(handle), inconclusive);
      assert.equal(count(calls, "check_correlated_admission"), 0);
      assert.equal(controller.state.admissionNotices?.[0].check, "idle");
      assert.equal(controller.state.admissionNotices?.[0].available, false);
      assert.ok(snapshots.some((state) => state.admissionNotices?.[0]?.check === "checking"));
      assert.equal(snapshots[snapshots.length - 1].admissionNotices?.[0]?.check, "idle");
    } finally {
      controller.dispose();
    }
  });

  it("rechecks epoch and binding after the synchronous dismissing emit before dispatch", async () => {
    let sequence = 0;
    let triggered = false;
    const calls: Call[] = [];
    const invoke = async (command: string, args?: Record<string, unknown>): Promise<unknown> => {
      calls.push({ command, args });
      if (command === "list_downloads_snapshot") return { epoch: 1, streamSeq: 0, items: [] };
      if (command === "disconnect_surge") return undefined;
      if (command === "reserve_correlated_admission") return { id: fixtureId(++sequence) };
      if (command === "add_correlated_admission") throw new Error("lost");
      if (command === "release_correlated_admission") return undefined;
      throw new Error("unexpected command");
    };
    const controller = new NativeQueueController(
      invoke,
      (state) => {
        if (!triggered && state.admissionNotices?.[0]?.dismissing === true) {
          triggered = true;
          void controller.disconnect();
        }
      },
      60_000,
    );
    controller.state.phase = "connected";
    controller.state.managed = true;
    try {
      await controller.add(URL);
      const handle = controller.state.admissionNotices![0].handle;
      assert.equal(await controller.dismissAdmission(handle), false);
      assert.equal(count(calls, "release_correlated_admission"), 0);
      const kept = controller.state.admissionNotices?.[0];
      assert.ok(kept, "notice is kept when dismissal races a connection change");
      assert.equal(kept.dismissing, false);
      assert.equal(kept.available, false);
      assert.match(kept.error ?? "", /dismiss again/i);

      assert.equal(await controller.dismissAdmission(handle), true);
      assert.equal(count(calls, "release_correlated_admission"), 0);
      assert.deepEqual(controller.state.admissionNotices, []);
    } finally {
      controller.dispose();
    }
  });
});
