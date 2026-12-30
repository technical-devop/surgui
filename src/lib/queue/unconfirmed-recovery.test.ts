import { describe, it } from "node:test";
import assert from "node:assert/strict";
import {
  NativeQueueController,
  projectBatchRecovery,
  type BatchRecovery,
  type BatchResult,
  type InvokeFn,
} from "./native-controller.ts";
import {
  appendRecoveryLines,
  mergeRecoverableLines,
} from "./queue.ts";
import {
  buildUnconfirmedRestoreEntries,
  orderedRecoveryLines,
  restoreUnconfirmedToDraft,
  type UnconfirmedRestoreEntry,
} from "./unconfirmed-restore.ts";

const TEST_ENDPOINT = "http://127.0.0.1:9";
const TEST_TOKEN = "test-only-token-recovery";

type InvokeCall = { command: string; args?: Record<string, unknown> };
type InvokeHandler = (command: string, args?: Record<string, unknown>) => unknown;

interface Deferred<T> {
  promise: Promise<T>;
  resolve: (value: T) => void;
  reject: (reason?: unknown) => void;
}

function deferred<T>(): Deferred<T> {
  let resolve!: (value: T) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

function requiredStringArg(args: Record<string, unknown> | undefined, key: string): string {
  const value = args?.[key];
  if (typeof value !== "string") {
    throw new Error(`expected string invoke arg: ${key}`);
  }
  return value;
}

function makeInvoke(handler: InvokeHandler): { invoke: InvokeFn; calls: InvokeCall[] } {
  const calls: InvokeCall[] = [];
  const invoke: InvokeFn = async (command, args) => {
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

async function waitFor(predicate: () => boolean, label: string): Promise<void> {
  for (let i = 0; i < 400; i++) {
    if (predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 1));
  }
  throw new Error(`timed out waiting for ${label}`);
}

function normalRestoreEntries(result: BatchResult): UnconfirmedRestoreEntry[] {
  return buildUnconfirmedRestoreEntries(
    orderedRecoveryLines(result.results, {
      ambiguous: result.unconfirmed,
      recoverable: result.recoverable,
    }),
  );
}

function detachedRestoreEntries(recovery: BatchRecovery): UnconfirmedRestoreEntry[] {
  return buildUnconfirmedRestoreEntries(
    orderedRecoveryLines(recovery.results, {
      ambiguous: recovery.uncertain,
      unsent: recovery.unsent,
      rejected: recovery.rejected,
    }),
  );
}

describe("unconfirmed batch recovery", () => {
  it("keeps ambiguous signed links out of the default draft and submission", async () => {
    const sent: string[] = [];
    const uncertain = "https://example.com/a?signature=private";
    const unsent = "https://example.com/b?signature=private";
    const invoke: InvokeFn = async (command, args) => {
      if (command === "connect_surge" || command === "list_downloads") return [];
      if (command === "list_downloads_snapshot") return { epoch: 1, streamSeq: 0, items: [] };
      if (command === "add_download") {
        sent.push(requiredStringArg(args, "url"));
        if (sent.length === 1) throw new Error("timeout");
        return "duplicate";
      }
      throw new Error("unexpected command");
    };
    const controller = new NativeQueueController(invoke, () => {}, 60_000);
    try {
      await controller.connect("http://127.0.0.1:9", "test-token");
      const result = await controller.addBatch(`${uncertain}\n${unsent}`);
      assert.deepEqual(result.recoverable, [unsent]);
      assert.deepEqual(result.unconfirmed, [uncertain]);
      await controller.addBatch(result.recoverable.join("\n"));
      assert.deepEqual(sent, [uncertain, unsent]);
      assert.ok(!JSON.stringify(controller.state).includes("signature=private"));
    } finally { controller.dispose(); }
  });

  it("projects only safe-to-edit detached lines in original order", () => {
    const projected = projectBatchRecovery({ id: 1, acceptedCount: 0,
      results: [
        { index: 0, line: "redacted", status: "invalid", message: "" },
        { index: 1, line: "redacted", status: "ambiguous", message: "" },
        { index: 2, line: "redacted", status: "unattempted", message: "" },
      ], uncertain: ["secret-a"], unsent: ["secret-b"], rejected: ["invalid"] });
    assert.deepEqual(projected.lines, ["invalid", "secret-b"]);
    assert.deepEqual(projected.unconfirmed, ["secret-a"]);
    assert.ok(!JSON.stringify(projected.view).includes("secret-a"));
  });

  it("appends without changing existing draft or dropping duplicate lines", () => {
    assert.equal(appendRecoveryLines("  original\n", ["same", "same"]), "  original\nsame\nsame");
  });
});

describe("confirmed restore ordering", () => {
  it("restores a normal ambiguous A before its later B and only on confirmation", async () => {
    const a = "https://example.com/a.bin?signature=a-secret";
    const b = "https://example.com/b.bin?signature=b-secret";
    const sent: string[] = [];
    const invoke: InvokeFn = async (command, args) => {
      if (command === "connect_surge" || command === "list_downloads") return [];
      if (command === "list_downloads_snapshot") return { epoch: 1, streamSeq: 0, items: [] };
      if (command === "add_download") {
        sent.push(requiredStringArg(args, "url"));
        throw new Error("timeout");
      }
      throw new Error("unexpected command");
    };
    const controller = new NativeQueueController(invoke, () => {}, 60_000);
    try {
      await controller.connect(TEST_ENDPOINT, TEST_TOKEN);
      const result = await controller.addBatch(`${a}\n${b}`);
      const draft = mergeRecoverableLines("", result.recoverable);
      const entries = normalRestoreEntries(result);
      const blocked = restoreUnconfirmedToDraft({
        draft,
        unconfirmed: result.unconfirmed,
        entries,
        confirmed: false,
        busy: false,
      });
      assert.equal(blocked.applied, false);
      assert.equal(blocked.draft, b);
      const restored = restoreUnconfirmedToDraft({
        draft,
        unconfirmed: result.unconfirmed,
        entries,
        confirmed: true,
        busy: false,
      });
      assert.equal(restored.draft, `${a}\n${b}`);
      assert.deepEqual(sent, [a]);
    } finally { controller.dispose(); }
  });

  it("restores a detached uncertain A before its unsent B after raw disposal", async () => {
    const a = "https://example.com/a.bin?signature=a-secret";
    const b = "https://example.com/b.bin?signature=b-secret";
    const started = deferred<undefined>();
    const release = deferred<string>();
    const sent: string[] = [];
    const invoke: InvokeFn = async (command, args) => {
      if (command === "connect_surge" || command === "list_downloads") return [];
      if (command === "disconnect_surge") return { ok: true };
      if (command === "add_download") {
        const url = requiredStringArg(args, "url");
        sent.push(url);
        if (url === a) {
          started.resolve(undefined);
          return release.promise;
        }
        throw new Error(`unexpected add url: ${url}`);
      }
      throw new Error("unexpected command");
    };
    const controller = new NativeQueueController(invoke, () => {}, 60_000);
    try {
      await controller.connect(TEST_ENDPOINT, TEST_TOKEN);
      const batch = controller.addBatch(`${a}\n${b}`);
      await started.promise;
      await controller.disconnect();
      const recovery = controller.drainBatchRecoveries()[0];
      const entries = detachedRestoreEntries(recovery);
      const projected = projectBatchRecovery(recovery);
      recovery.uncertain.length = 0;
      recovery.unsent.length = 0;
      recovery.rejected.length = 0;
      recovery.results.length = 0;
      assert.deepEqual(projected.lines, [b]);
      assert.deepEqual(projected.unconfirmed, [a]);
      const restored = restoreUnconfirmedToDraft({
        draft: projected.lines.join("\n"),
        unconfirmed: projected.unconfirmed,
        entries,
        confirmed: true,
        busy: true,
      });
      assert.equal(restored.applied, false);
      assert.equal(restored.draft, b);
      const applied = restoreUnconfirmedToDraft({
        draft: projected.lines.join("\n"),
        unconfirmed: projected.unconfirmed,
        entries,
        confirmed: true,
        busy: false,
      });
      assert.equal(applied.draft, `${a}\n${b}`);
      assert.deepEqual(sent, [a]);
      release.resolve("queued");
      await batch;
      assert.equal(sent.length, 1);
      assert.ok(!JSON.stringify(controller.state).includes("signature="));
    } finally { controller.dispose(); }
  });

  it("respects edited, reordered and deleted tails without resurrecting them", () => {
    const a = "https://example.com/a.bin?signature=a-secret";
    const b = "https://example.com/b.bin?signature=b-secret";
    const c = "https://example.com/c.bin?signature=c-secret";
    const entries: UnconfirmedRestoreEntry[] = buildUnconfirmedRestoreEntries([
      { line: a, kind: "ambiguous" },
      { line: b, kind: "recoverable" },
      { line: c, kind: "recoverable" },
    ]);
    const reordered = restoreUnconfirmedToDraft({
      draft: `keep\n${c}\n${b}`,
      unconfirmed: [a],
      entries,
      confirmed: true,
      busy: false,
    });
    assert.equal(reordered.draft, `keep\n${a}\n${c}\n${b}`);
    const edited = restoreUnconfirmedToDraft({
      draft: `keep\n${b}-edited\n${c}`,
      unconfirmed: [a],
      entries,
      confirmed: true,
      busy: false,
    });
    assert.equal(edited.draft, `keep\n${b}-edited\n${a}\n${c}`);
    const deleted = restoreUnconfirmedToDraft({
      draft: "keep",
      unconfirmed: [a],
      entries,
      confirmed: true,
      busy: false,
    });
    assert.equal(deleted.draft, `keep\n${a}`);
    assert.ok(!deleted.draft.includes(b));
    assert.ok(!deleted.draft.includes(c));
  });

  it("preserves order across batches and keeps duplicate lines intact", () => {
    const a1 = "https://example.com/a1.bin?signature=a1-secret";
    const b1 = "https://example.com/b1.bin?signature=b1-secret";
    const a2 = "https://example.com/a2.bin?signature=a2-secret";
    const b2 = "https://example.com/b2.bin?signature=b2-secret";
    const entries: UnconfirmedRestoreEntry[] = [
      ...buildUnconfirmedRestoreEntries([
        { line: a1, kind: "ambiguous" },
        { line: b1, kind: "recoverable" },
      ]),
      ...buildUnconfirmedRestoreEntries([
        { line: a2, kind: "ambiguous" },
        { line: b2, kind: "recoverable" },
      ]),
    ];
    const restored = restoreUnconfirmedToDraft({
      draft: `newer\n${b1}\n${b2}`,
      unconfirmed: [a1, a2],
      entries,
      confirmed: true,
      busy: false,
    });
    assert.equal(restored.draft, `newer\n${a1}\n${b1}\n${a2}\n${b2}`);

    const duplicateA = "https://example.com/dup-a.bin?signature=a-secret";
    const duplicateB = "https://example.com/dup-b.bin?signature=b-secret";
    const duplicateEntries: UnconfirmedRestoreEntry[] = [
      { line: duplicateA, laterLines: [duplicateB, duplicateB] },
      { line: duplicateA, laterLines: [duplicateB] },
    ];
    const duplicates = restoreUnconfirmedToDraft({
      draft: `keep\n${duplicateB}\n${duplicateB}`,
      unconfirmed: [duplicateA, duplicateA],
      entries: duplicateEntries,
      confirmed: true,
      busy: false,
    });
    assert.equal(duplicates.draft, `keep\n${duplicateA}\n${duplicateB}\n${duplicateB}`);
  });
});

describe("mixed normal, manual, hash and collision batch recovery", () => {
  it("normal completion auto-recovers only definite failures and unsent lines", async () => {
    const accepted = "https://example.com/ok.bin?signature=ok-secret";
    const invalid = "ftp://example.com/bad?signature=bad-secret";
    const uncertain = "https://example.com/maybe.bin?signature=maybe-secret";
    const tail = "https://example.com/tail.bin?signature=tail-secret";
    const seen: string[] = [];
    const { invoke } = makeInvoke((command, args) => {
      if (command === "connect_surge") return [];
      if (command === "list_downloads") return [];
      if (command === "disconnect_surge") return { ok: true };
      if (command === "add_download") {
        const url = requiredStringArg(args, "url");
        seen.push(url);
        if (url === accepted) return "duplicate";
        if (url === uncertain) throw new Error("timeout");
        throw new Error(`unexpected add url: ${url}`);
      }
      throw new Error(`unexpected command: ${command}`);
    });
    const c = new NativeQueueController(invoke, () => {}, 60_000);
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      const result = await c.addBatch([accepted, invalid, uncertain, tail].join("\n"));
      assert.deepEqual(
        result.results.map((entry) => entry.status),
        ["duplicate", "invalid", "ambiguous", "unattempted"],
      );
      assert.deepEqual(result.recoverable, [invalid, tail]);
      assert.deepEqual(result.unconfirmed, [uncertain]);
      assert.deepEqual(seen, [accepted, uncertain], "invalid and unsent tail are never sent");
      assert.equal(c.drainBatchRecoveries().length, 0, "normal completion is not detached recovery");
      assert.ok(!JSON.stringify(result.results).includes("signature="));

      const newerDraft = "https://draft.example/typed.bin?signature=draft-secret";
      const automatic = mergeRecoverableLines(newerDraft, result.recoverable);
      assert.ok(automatic.startsWith(newerDraft), "newer draft stays intact first");
      assert.ok(automatic.includes(invalid));
      assert.ok(automatic.includes(tail));
      assert.ok(!automatic.includes(uncertain), "uncertain signed URL is not restored automatically");
      assert.equal(
        mergeRecoverableLines(automatic, result.recoverable),
        automatic,
        "re-merging the same recovery never duplicates lines",
      );

      const entries = normalRestoreEntries(result);
      const blocked = restoreUnconfirmedToDraft({
        draft: automatic,
        unconfirmed: result.unconfirmed,
        entries,
        confirmed: false,
        busy: false,
      });
      assert.equal(blocked.applied, false);
      assert.equal(blocked.draft, automatic);

      const restored = restoreUnconfirmedToDraft({
        draft: automatic,
        unconfirmed: result.unconfirmed,
        entries,
        confirmed: true,
        busy: false,
      });
      assert.equal(restored.applied, true);
      assert.equal(restored.draft, `${newerDraft}\n${invalid}\n${uncertain}\n${tail}`);
      assert.deepEqual(restored.remaining, []);
    } finally {
      c.dispose();
    }
  });

  it("detached reconnect merges only unsent lines once and preserves a newer draft", async () => {
    const accepted = "https://example.com/head.bin?signature=head-secret";
    const uncertain = "https://example.com/inflight.bin?signature=inflight-secret";
    const tail = "https://example.com/tail.bin?signature=tail-secret";
    const newerDraft = "https://draft.example/typed.bin?signature=draft-secret";
    const started = deferred<undefined>();
    const release = deferred<string>();
    const { invoke } = makeInvoke((command, args) => {
      if (command === "connect_surge") return [];
      if (command === "list_downloads") return [];
      if (command === "disconnect_surge") return { ok: true };
      if (command === "add_download") {
        const url = requiredStringArg(args, "url");
        if (url === accepted) return "queued";
        if (url === uncertain) {
          started.resolve(undefined);
          return release.promise;
        }
        throw new Error(`unexpected add url: ${url}`);
      }
      throw new Error(`unexpected command: ${command}`);
    });
    const c = new NativeQueueController(invoke, () => {}, 60_000);
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      const batch = c.addBatch([accepted, uncertain, tail].join("\n"));
      await started.promise;
      await c.disconnect();
      const recovery = c.drainBatchRecoveries()[0];
      assert.equal(recovery.acceptedCount, 1);
      assert.deepEqual(recovery.uncertain, [uncertain]);
      assert.deepEqual(recovery.unsent, [tail]);
      const entries = detachedRestoreEntries(recovery);
      const projected = projectBatchRecovery(recovery);
      assert.deepEqual(projected.lines, [tail]);
      assert.deepEqual(projected.unconfirmed, [uncertain]);
      assert.ok(!JSON.stringify(projected.view).includes("signature="));

      const merged = mergeRecoverableLines(newerDraft, projected.lines);
      assert.equal(merged, `${newerDraft}\n${tail}`);
      assert.equal(
        mergeRecoverableLines(merged, projected.lines),
        merged,
        "restoring the same recovery twice must not duplicate the tail",
      );
      const restored = restoreUnconfirmedToDraft({
        draft: merged,
        unconfirmed: projected.unconfirmed,
        entries,
        confirmed: true,
        busy: false,
      });
      assert.equal(restored.draft, `${newerDraft}\n${uncertain}\n${tail}`);
      assert.equal(
        restoreUnconfirmedToDraft({
          draft: restored.draft,
          unconfirmed: projected.unconfirmed,
          entries,
          confirmed: true,
          busy: false,
        }).draft,
        restored.draft,
        "an explicit repeat restore must not duplicate the uncertain line",
      );
      assert.equal(c.drainBatchRecoveries().length, 0);

      release.resolve("queued");
      await batch;
      assert.equal(c.drainBatchRecoveries().length, 0, "late settlement must not duplicate recovery");
      assert.ok(!JSON.stringify(c.state).includes("signature="));
    } finally {
      c.dispose();
    }
  });

  it("manual hash=false options route keeps the same split", async () => {
    const uncertain = "https://example.com/manual-maybe.bin?signature=manual-secret";
    const tail = "https://example.com/manual-tail.bin?signature=manual-tail-secret";
    const { invoke, calls } = makeInvoke((command, args) => {
      if (command === "connect_surge") return [];
      if (command === "list_downloads") return [];
      if (command === "disconnect_surge") return { ok: true };
      if (command === "add_download_with_options") {
        assert.equal(args?.url, uncertain);
        assert.equal(args?.hash, false);
        throw new Error("timeout");
      }
      throw new Error(`unexpected command: ${command}`);
    });
    const c = new NativeQueueController(invoke, () => {}, 60_000);
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      const result = await c.addBatch(`${uncertain}\n${tail}`, false);
      assert.deepEqual(
        result.results.map((entry) => entry.status),
        ["ambiguous", "unattempted"],
      );
      assert.deepEqual(result.recoverable, [tail]);
      assert.deepEqual(result.unconfirmed, [uncertain]);
      assert.equal(calls.filter((call) => call.command === "add_download_with_options").length, 1);
      assert.equal(calls.filter((call) => call.command === "add_download").length, 0);
      assert.equal(c.drainBatchRecoveries().length, 0);
    } finally {
      c.dispose();
    }
  });

  it("hash=true detached batch preserves the uncertain signed URL privately", async () => {
    const head = "https://example.com/hash-ok.bin?signature=hash-ok-secret";
    const uncertain = "https://example.com/hash-maybe.bin?signature=hash-maybe-secret";
    const tail = "https://example.com/hash-tail.bin?signature=hash-tail-secret";
    const started = deferred<undefined>();
    const release = deferred<{ status: string; id: string; hashRecorded: boolean }>();
    const { invoke, calls } = makeInvoke((command, args) => {
      if (command === "connect_surge") return [];
      if (command === "list_downloads") return [];
      if (command === "disconnect_surge") return { ok: true };
      if (command === "add_download_with_options") {
        assert.equal(args?.hash, true, "the whole batch keeps its snapshotted hash choice");
        const url = requiredStringArg(args, "url");
        if (url === head) return { status: "queued", id: "dl-hash-1", hashRecorded: true };
        if (url === uncertain) {
          started.resolve(undefined);
          return release.promise;
        }
        throw new Error(`unexpected add url: ${url}`);
      }
      throw new Error(`unexpected command: ${command}`);
    });
    const c = new NativeQueueController(invoke, () => {}, 60_000);
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      const batch = c.addBatch([head, uncertain, tail].join("\n"), true);
      await started.promise;
      await c.disconnect();
      const recoveries = c.drainBatchRecoveries();
      assert.equal(recoveries.length, 1);
      const recovery = recoveries[0];
      assert.equal(recovery.acceptedCount, 1);
      assert.deepEqual(recovery.uncertain, [uncertain]);
      assert.deepEqual(recovery.unsent, [tail]);
      assert.deepEqual(
        recovery.results.map((entry) => entry.status),
        ["queued", "ambiguous", "unattempted"],
      );
      const projected = projectBatchRecovery(recovery);
      assert.deepEqual(projected.lines, [tail]);
      assert.deepEqual(projected.unconfirmed, [uncertain]);
      assert.ok(!JSON.stringify(projected.view).includes("signature="));
      assert.ok(!JSON.stringify(c.state).includes("signature="));
      assert.equal(c.drainBatchRecoveries().length, 0);

      release.resolve({ status: "queued", id: "dl-hash-2", hashRecorded: true });
      await batch;
      assert.equal(c.drainBatchRecoveries().length, 0, "stale settlement must not duplicate recovery");
      assert.equal(
        calls.filter((call) => call.command === "add_download_with_options").length,
        2,
        "neither the uncertain line nor the unsent tail is retried",
      );
    } finally {
      c.dispose();
    }
  });

  it("collision prompt pending on reconnect is unsent and never decides", async () => {
    const line = "https://example.com/collision-pending.bin?signature=collision-secret";
    const tail = "https://example.com/collision-tail.bin?signature=collision-tail-secret";
    const { invoke, calls } = makeInvoke((command) => {
      if (command === "connect_surge") return [];
      if (command === "list_downloads") return [];
      if (command === "disconnect_surge") return { ok: true };
      if (command === "add_download_with_options") {
        return { status: "collision", collision: { handle: "pending-handle", filename: "file.iso" } };
      }
      throw new Error(`unexpected command: ${command}`);
    });
    const c = new NativeQueueController(invoke, () => {}, 60_000);
    let batch: Promise<BatchResult> | null = null;
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      batch = c.addBatch([line, tail].join("\n"), false);
      await waitFor(() => c.state.collision?.phase === "pending", "collision prompt");
      await c.disconnect();
      const recoveries = c.drainBatchRecoveries();
      assert.equal(recoveries.length, 1);
      assert.deepEqual(recoveries[0].uncertain, [], "no decision POST was sent");
      assert.deepEqual(recoveries[0].unsent, [line, tail]);
      const projected = projectBatchRecovery(recoveries[0]);
      assert.deepEqual(projected.lines, [line, tail]);
      assert.deepEqual(projected.unconfirmed, []);
      assert.equal(calls.filter((call) => call.command === "resolve_download_collision").length, 0);
      assert.ok(batch);
      await batch;
      batch = null;
      assert.equal(c.drainBatchRecoveries().length, 0, "stale settlement must not duplicate recovery");
    } finally {
      c.dispose();
      if (batch) void batch.catch(() => {});
    }
  });

  it("collision decision in flight on reconnect is uncertain and the tail is unsent", async () => {
    const line = "https://example.com/collision-inflight.bin?signature=collision-secret";
    const tail = "https://example.com/collision-tail.bin?signature=collision-tail-secret";
    const releaseDecision: { resolve: ((value: unknown) => void) | null } = { resolve: null };
    const { invoke, calls } = makeInvoke((command, args) => {
      if (command === "connect_surge") return [];
      if (command === "list_downloads") return [];
      if (command === "disconnect_surge") return { ok: true };
      if (command === "add_download_with_options") {
        return { status: "collision", collision: { handle: "inflight-handle", filename: "file.iso" } };
      }
      if (command === "resolve_download_collision") {
        assert.equal(args?.handle, "inflight-handle");
        assert.equal(args?.action, "download_anyway");
        return new Promise<unknown>((resolve) => {
          releaseDecision.resolve = resolve;
        });
      }
      throw new Error(`unexpected command: ${command}`);
    });
    const c = new NativeQueueController(invoke, () => {}, 60_000);
    let batch: Promise<BatchResult> | null = null;
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      batch = c.addBatch([line, tail].join("\n"), false);
      await waitFor(() => c.state.collision?.phase === "pending", "collision prompt");
      assert.equal(c.resolveCollision("download_anyway"), true);
      await waitFor(() => typeof releaseDecision.resolve === "function", "decision POST in flight");
      await c.disconnect();
      const recoveries = c.drainBatchRecoveries();
      assert.equal(recoveries.length, 1);
      assert.equal(recoveries[0].acceptedCount, 0);
      assert.deepEqual(recoveries[0].uncertain, [line]);
      assert.deepEqual(recoveries[0].unsent, [tail]);
      assert.deepEqual(
        recoveries[0].results.map((entry) => entry.status),
        ["ambiguous", "unattempted"],
      );
      assert.ok(!JSON.stringify(recoveries[0].results).includes("signature="));
      assert.equal(calls.filter((call) => call.command === "resolve_download_collision").length, 1);

      assert.ok(releaseDecision.resolve);
      releaseDecision.resolve({ status: "queued", id: "dl-collision", filename: "file.iso" });
      assert.ok(batch);
      await batch;
      batch = null;
      assert.equal(c.drainBatchRecoveries().length, 0, "late reply must not duplicate recovery");
      assert.equal(
        calls.filter((call) => call.command === "add_download_with_options").length,
        1,
        "nothing is retried automatically",
      );
    } finally {
      c.dispose();
      if (batch) void batch.catch(() => {});
    }
  });

  it("pending collision A+A+B keeps A safe unsent and suppresses only the later repeat", async () => {
    const a = "https://example.com/dup-pending-collision-a.bin?signature=a-secret";
    const b = "https://example.com/dup-pending-collision-b.bin?signature=b-secret";
    let prompts = 0;
    const { invoke, calls } = makeInvoke((command, args) => {
      if (command === "connect_surge") return [];
      if (command === "list_downloads") return [];
      if (command === "disconnect_surge") return { ok: true };
      if (command === "add_download_with_options") {
        const url = requiredStringArg(args, "url");
        if (url !== a) throw new Error(`unexpected add url: ${url}`);
        prompts += 1;
        return {
          status: "collision",
          collision: { handle: "pending-dup-handle", filename: "a.bin" },
        };
      }
      throw new Error(`unexpected command: ${command}`);
    });
    const c = new NativeQueueController(invoke, () => {}, 60_000);
    let batch: Promise<BatchResult> | null = null;
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      batch = c.addBatch(`${a}\n${a}\n${b}`, false);
      await waitFor(() => c.state.collision?.phase === "pending", "collision prompt");
      assert.equal(prompts, 1, "only the first A opens the collision prompt");
      assert.equal(c.state.collision?.handle, "pending-dup-handle");
      assert.equal(calls.filter((call) => call.command === "resolve_download_collision").length, 0);
      await c.disconnect();
      const recoveries = c.drainBatchRecoveries();
      assert.equal(recoveries.length, 1);
      const recovery = recoveries[0];
      assert.equal(recovery.acceptedCount, 0);
      assert.deepEqual(recovery.uncertain, [], "no decision was dispatched");
      assert.deepEqual(recovery.unsent, [a, b]);
      assert.deepEqual(recovery.rejected, []);
      assert.deepEqual(
        recovery.results.map((entry) => entry.status),
        ["unattempted", "duplicateInBatch", "unattempted"],
      );
      const projected = projectBatchRecovery(recovery);
      assert.deepEqual(projected.lines, [a, b]);
      assert.deepEqual(projected.unconfirmed, []);
      assert.equal(projected.view.uncertainCount, 0);
      assert.equal(projected.view.unsentCount, 2);
      assert.ok(!JSON.stringify(recovery.results).includes("signature="));
      assert.ok(!JSON.stringify(projected.view).includes("signature="));
      assert.ok(!JSON.stringify(c.state).includes("signature="));
      assert.equal(
        calls.filter((call) => call.command === "add_download_with_options").length,
        1,
        "no unintended resend of A or B",
      );
      assert.equal(calls.filter((call) => call.command === "resolve_download_collision").length, 0);
      assert.ok(batch);
      await batch;
      batch = null;
      assert.equal(c.drainBatchRecoveries().length, 0, "late settlement must not duplicate recovery");
      assert.equal(
        calls.filter((call) => call.command === "add_download_with_options").length,
        1,
        "nothing is retried automatically",
      );
      assert.equal(calls.filter((call) => call.command === "resolve_download_collision").length, 0);
      assert.equal(prompts, 1, "exactly one prompt");
    } finally {
      c.dispose();
      if (batch) void batch.catch(() => {});
    }
  });

  it("collision decision in flight for A+A+B keeps A private uncertain and suppresses the repeat", async () => {
    const a = "https://example.com/dup-inflight-collision-a.bin?signature=a-secret";
    const b = "https://example.com/dup-inflight-collision-b.bin?signature=b-secret";
    const releaseDecision: { resolve: ((value: unknown) => void) | null } = { resolve: null };
    let prompts = 0;
    const { invoke, calls } = makeInvoke((command, args) => {
      if (command === "connect_surge") return [];
      if (command === "list_downloads") return [];
      if (command === "disconnect_surge") return { ok: true };
      if (command === "add_download_with_options") {
        const url = requiredStringArg(args, "url");
        if (url !== a) throw new Error(`unexpected add url: ${url}`);
        prompts += 1;
        return {
          status: "collision",
          collision: { handle: "inflight-dup-handle", filename: "a.bin" },
        };
      }
      if (command === "resolve_download_collision") {
        assert.equal(args?.handle, "inflight-dup-handle");
        assert.equal(args?.action, "download_anyway");
        return new Promise<unknown>((resolve) => {
          releaseDecision.resolve = resolve;
        });
      }
      throw new Error(`unexpected command: ${command}`);
    });
    const c = new NativeQueueController(invoke, () => {}, 60_000);
    let batch: Promise<BatchResult> | null = null;
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      batch = c.addBatch(`${a}\n${a}\n${b}`, false);
      await waitFor(() => c.state.collision?.phase === "pending", "collision prompt");
      assert.equal(prompts, 1, "only the first A opens the collision prompt");
      assert.equal(c.resolveCollision("download_anyway"), true);
      await waitFor(() => typeof releaseDecision.resolve === "function", "decision POST in flight");
      await c.disconnect();
      const recoveries = c.drainBatchRecoveries();
      assert.equal(recoveries.length, 1);
      const recovery = recoveries[0];
      assert.equal(recovery.acceptedCount, 0);
      assert.deepEqual(recovery.uncertain, [a], "the dispatched decision stays ambiguous privately");
      assert.deepEqual(recovery.unsent, [b]);
      assert.deepEqual(recovery.rejected, []);
      assert.deepEqual(
        recovery.results.map((entry) => entry.status),
        ["ambiguous", "duplicateInBatch", "unattempted"],
      );
      const projected = projectBatchRecovery(recovery);
      assert.deepEqual(projected.lines, [b]);
      assert.deepEqual(projected.unconfirmed, [a]);
      assert.deepEqual([...projected.unconfirmed, ...projected.lines], [a, b]);
      assert.equal(projected.view.uncertainCount, 1);
      assert.equal(projected.view.unsentCount, 1);
      assert.ok(!JSON.stringify(recovery.results).includes("signature="));
      assert.ok(!JSON.stringify(projected.view).includes("signature="));
      assert.equal(
        calls.filter((call) => call.command === "add_download_with_options").length,
        1,
        "the in-flight URL and its repeat are never sent again",
      );
      assert.equal(calls.filter((call) => call.command === "resolve_download_collision").length, 1);
      assert.ok(releaseDecision.resolve);
      releaseDecision.resolve({ status: "queued", id: "dl-inflight-dup", filename: "a.bin" });
      assert.ok(batch);
      await batch;
      batch = null;
      assert.equal(c.drainBatchRecoveries().length, 0, "late reply must not duplicate recovery");
      assert.equal(
        calls.filter((call) => call.command === "add_download_with_options").length,
        1,
        "nothing is retried automatically",
      );
      assert.equal(calls.filter((call) => call.command === "resolve_download_collision").length, 1);
      assert.equal(prompts, 1, "exactly one prompt");
      assert.ok(!JSON.stringify(c.state).includes("signature="));
    } finally {
      c.dispose();
      if (batch) void batch.catch(() => {});
    }
  });
});

describe("batch duplicate suppression on recovery", () => {
  it("normal A+A ambiguous reports the repeat duplicateInBatch and keeps B unsent", async () => {
    const a = "https://example.com/dup-normal-a.bin?signature=a-secret";
    const b = "https://example.com/dup-normal-b.bin?signature=b-secret";
    const { invoke, calls } = makeInvoke((command, args) => {
      if (command === "connect_surge") return [];
      if (command === "list_downloads") return [];
      if (command === "disconnect_surge") return { ok: true };
      if (command === "add_download") {
        const url = requiredStringArg(args, "url");
        if (url === a) throw new Error("timeout");
        throw new Error(`unexpected add url: ${url}`);
      }
      throw new Error(`unexpected command: ${command}`);
    });
    const c = new NativeQueueController(invoke, () => {}, 60_000);
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      const result = await c.addBatch(`${a}\n${a}\n${b}`);
      assert.deepEqual(
        result.results.map((entry) => entry.status),
        ["ambiguous", "duplicateInBatch", "unattempted"],
      );
      assert.deepEqual(result.recoverable, [b]);
      assert.deepEqual(result.unconfirmed, [a]);
      assert.equal(
        calls.filter((call) => call.command === "add_download").length,
        1,
        "the repeated URL is never sent again",
      );
      assert.equal(c.drainBatchRecoveries().length, 0);
      assert.ok(!JSON.stringify(result.results).includes("signature="));
      assert.ok(!JSON.stringify(c.state).includes("signature="));
    } finally {
      c.dispose();
    }
  });

  it("detached A+A in flight keeps A private, labels the repeat duplicateInBatch and preserves B unsent", async () => {
    const a = "https://example.com/dup-detached-a.bin?signature=a-secret";
    const b = "https://example.com/dup-detached-b.bin?signature=b-secret";
    const started = deferred<undefined>();
    const release = deferred<string>();
    const { invoke, calls } = makeInvoke((command, args) => {
      if (command === "connect_surge") return [];
      if (command === "list_downloads") return [];
      if (command === "disconnect_surge") return { ok: true };
      if (command === "add_download") {
        const url = requiredStringArg(args, "url");
        if (url === a) {
          started.resolve(undefined);
          return release.promise;
        }
        throw new Error(`unexpected add url: ${url}`);
      }
      throw new Error(`unexpected command: ${command}`);
    });
    const c = new NativeQueueController(invoke, () => {}, 60_000);
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      const batch = c.addBatch(`${a}\n${a}\n${b}`);
      await started.promise;
      await c.disconnect();
      const recoveries = c.drainBatchRecoveries();
      assert.equal(recoveries.length, 1);
      const recovery = recoveries[0];
      assert.equal(recovery.acceptedCount, 0);
      assert.deepEqual(
        recovery.results.map((entry) => entry.status),
        ["ambiguous", "duplicateInBatch", "unattempted"],
      );
      assert.deepEqual(recovery.uncertain, [a]);
      assert.deepEqual(recovery.unsent, [b]);
      assert.deepEqual(recovery.rejected, []);
      assert.deepEqual(
        recovery.results.map((entry) => entry.line),
        ["Link 1", "Link 2", "Link 3"],
      );
      assert.deepEqual(recovery.results.map((entry) => entry.index), [0, 1, 2]);
      const projected = projectBatchRecovery(recovery);
      assert.deepEqual(projected.lines, [b]);
      assert.deepEqual(projected.unconfirmed, [a]);
      assert.deepEqual(
        projected.view.results.map((entry) => entry.line),
        ["Link 1", "Link 2", "Link 3"],
      );
      assert.ok(!JSON.stringify(recovery.results).includes("example.com"));
      assert.deepEqual(projected.view.results.map((entry) => entry.index), [0, 1, 2]);
      assert.equal(projected.view.uncertainCount, 1);
      assert.equal(projected.view.unsentCount, 1);
      assert.ok(!JSON.stringify(projected.view).includes("signature="));
      assert.ok(!JSON.stringify(projected.view).includes("example.com"));
      assert.equal(
        calls.filter((call) => call.command === "add_download").length,
        1,
        "the in-flight URL is never sent again",
      );
      release.resolve("queued");
      await batch;
      assert.equal(c.drainBatchRecoveries().length, 0, "late settlement must not add recovery");
      assert.equal(
        calls.filter((call) => call.command === "add_download").length,
        1,
        "neither the ambiguous link nor its repeat is retried automatically",
      );
      assert.ok(!JSON.stringify(c.state).includes("signature="));
    } finally {
      c.dispose();
    }
  });

  it("accepted A then B ambiguous then A reports the trailing A duplicateInBatch", async () => {
    const a = "https://example.com/dup-accepted-a.bin?signature=a-secret";
    const b = "https://example.com/dup-accepted-b.bin?signature=b-secret";
    const sent: string[] = [];
    const { invoke, calls } = makeInvoke((command, args) => {
      if (command === "connect_surge") return [];
      if (command === "list_downloads") return [];
      if (command === "disconnect_surge") return { ok: true };
      if (command === "add_download") {
        const url = requiredStringArg(args, "url");
        sent.push(url);
        if (url === a) return "queued";
        if (url === b) throw new Error("timeout");
        throw new Error(`unexpected add url: ${url}`);
      }
      throw new Error(`unexpected command: ${command}`);
    });
    const c = new NativeQueueController(invoke, () => {}, 60_000);
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      const result = await c.addBatch(`${a}\n${b}\n${a}`);
      assert.deepEqual(
        result.results.map((entry) => entry.status),
        ["queued", "ambiguous", "duplicateInBatch"],
      );
      assert.deepEqual(result.recoverable, []);
      assert.deepEqual(result.unconfirmed, [b]);
      assert.deepEqual(sent, [a, b]);
      assert.equal(
        calls.filter((call) => call.command === "add_download").length,
        2,
        "the second A is never sent after the ambiguous B",
      );
      assert.equal(c.drainBatchRecoveries().length, 0);
      assert.ok(!JSON.stringify(result.results).includes("signature="));
      assert.ok(!JSON.stringify(c.state).includes("signature="));
    } finally {
      c.dispose();
    }
  });

  it("B+B entirely unattempted keeps exactly one safe B", async () => {
    const b = "https://example.com/dup-unsent-b.bin?signature=b-secret";
    const { invoke, calls } = makeInvoke((command) => {
      if (command === "connect_surge") return [];
      if (command === "list_downloads") return [];
      if (command === "disconnect_surge") return { ok: true };
      if (command === "add_download") throw new Error("must not send an unattempted URL");
      throw new Error(`unexpected command: ${command}`);
    });
    const c = new NativeQueueController(invoke, () => {}, 60_000);
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      await c.disconnect();
      const result = await c.addBatch(`${b}\n${b}`);
      assert.deepEqual(
        result.results.map((entry) => entry.status),
        ["unattempted", "duplicateInBatch"],
      );
      assert.deepEqual(result.recoverable, [b]);
      assert.deepEqual(result.unconfirmed, []);
      assert.equal(
        calls.filter((call) => call.command === "add_download").length,
        0,
        "an entirely unattempted batch sends nothing",
      );
      assert.equal(c.drainBatchRecoveries().length, 0);
      assert.ok(!JSON.stringify(result.results).includes("signature="));
      assert.ok(!JSON.stringify(c.state).includes("signature="));
    } finally {
      c.dispose();
    }
  });
});
