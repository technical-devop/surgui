import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { NativeQueueController, projectBatchRecovery } from "./native-controller.ts";
import {
  appendRecoveryLines,
  mergeRecoverableLines,
} from "./queue.ts";
import { restoreUnconfirmedToDraft } from "./unconfirmed-restore.ts";

const TEST_ENDPOINT = "http://127.0.0.1:9";
const TEST_TOKEN = "test-only-token-recovery";

function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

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

async function waitFor(predicate, label) {
  for (let i = 0; i < 400; i++) {
    if (predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 1));
  }
  throw new Error(`timed out waiting for ${label}`);
}

describe("unconfirmed batch recovery", () => {
  it("keeps ambiguous signed links out of the default draft and submission", async () => {
    const sent = [];
    const uncertain = "https://example.com/a?signature=private";
    const unsent = "https://example.com/b?signature=private";
    const invoke = async (command, args) => {
      if (command === "connect_surge" || command === "list_downloads") return [];
      if (command === "list_downloads_snapshot") return { epoch: 1, streamSeq: 0, items: [] };
      if (command === "add_download") {
        sent.push(args?.url);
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

describe("mixed normal, manual, hash and collision batch recovery", () => {
  it("normal completion auto-recovers only definite failures and unsent lines", async () => {
    const accepted = "https://example.com/ok.bin?signature=ok-secret";
    const invalid = "ftp://example.com/bad?signature=bad-secret";
    const uncertain = "https://example.com/maybe.bin?signature=maybe-secret";
    const tail = "https://example.com/tail.bin?signature=tail-secret";
    const seen = [];
    const { invoke } = makeInvoke((command, args) => {
      if (command === "connect_surge") return [];
      if (command === "list_downloads") return [];
      if (command === "disconnect_surge") return { ok: true };
      if (command === "add_download") {
        seen.push(args.url);
        if (args.url === accepted) return "duplicate";
        if (args.url === uncertain) throw new Error("timeout");
        throw new Error(`unexpected add url: ${args.url}`);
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

      const blocked = restoreUnconfirmedToDraft({
        draft: automatic,
        unconfirmed: result.unconfirmed,
        confirmed: false,
        busy: false,
      });
      assert.equal(blocked.applied, false);
      assert.equal(blocked.draft, automatic);

      const restored = restoreUnconfirmedToDraft({
        draft: automatic,
        unconfirmed: result.unconfirmed,
        confirmed: true,
        busy: false,
      });
      assert.equal(restored.applied, true);
      assert.equal(restored.draft, `${automatic}\n${uncertain}`);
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
    const started = deferred();
    const release = deferred();
    const { invoke } = makeInvoke((command, args) => {
      if (command === "connect_surge") return [];
      if (command === "list_downloads") return [];
      if (command === "disconnect_surge") return { ok: true };
      if (command === "add_download") {
        if (args.url === accepted) return "queued";
        if (args.url === uncertain) {
          started.resolve();
          return release.promise;
        }
        throw new Error(`unexpected add url: ${args.url}`);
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
        confirmed: true,
        busy: false,
      });
      assert.equal(restored.draft, `${merged}\n${uncertain}`);
      assert.equal(
        restoreUnconfirmedToDraft({
          draft: restored.draft,
          unconfirmed: projected.unconfirmed,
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
        assert.equal(args.url, uncertain);
        assert.equal(args.hash, false);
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
    const started = deferred();
    const release = deferred();
    const { invoke, calls } = makeInvoke((command, args) => {
      if (command === "connect_surge") return [];
      if (command === "list_downloads") return [];
      if (command === "disconnect_surge") return { ok: true };
      if (command === "add_download_with_options") {
        assert.equal(args.hash, true, "the whole batch keeps its snapshotted hash choice");
        if (args.url === head) return { status: "queued", id: "dl-hash-1", hashRecorded: true };
        if (args.url === uncertain) {
          started.resolve();
          return release.promise;
        }
        throw new Error(`unexpected add url: ${args.url}`);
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
    let batch = null;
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
    let releaseDecision = null;
    const { invoke, calls } = makeInvoke((command, args) => {
      if (command === "connect_surge") return [];
      if (command === "list_downloads") return [];
      if (command === "disconnect_surge") return { ok: true };
      if (command === "add_download_with_options") {
        return { status: "collision", collision: { handle: "inflight-handle", filename: "file.iso" } };
      }
      if (command === "resolve_download_collision") {
        assert.equal(args.handle, "inflight-handle");
        assert.equal(args.action, "download_anyway");
        return new Promise((resolve) => {
          releaseDecision = resolve;
        });
      }
      throw new Error(`unexpected command: ${command}`);
    });
    const c = new NativeQueueController(invoke, () => {}, 60_000);
    let batch = null;
    try {
      await c.connect(TEST_ENDPOINT, TEST_TOKEN);
      batch = c.addBatch([line, tail].join("\n"), false);
      await waitFor(() => c.state.collision?.phase === "pending", "collision prompt");
      assert.equal(c.resolveCollision("download_anyway"), true);
      await waitFor(() => typeof releaseDecision === "function", "decision POST in flight");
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

      releaseDecision({ status: "queued", id: "dl-collision", filename: "file.iso" });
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
});
