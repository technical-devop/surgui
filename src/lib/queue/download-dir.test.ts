// @ts-nocheck — exercised at runtime by node --test (type stripping).
// Focused coverage for the bounded default download folder choice.
// Mocked IPC only; no daemon, no filesystem, no secrets.
import { describe, it } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { NativeQueueController } from "./native-controller.ts";
import {
  MAX_DOWNLOAD_DIR_LENGTH,
  downloadDirByteLength,
  downloadDirErrorMessage,
  isFolderPickerResultStale,
  normalizePickedFolder,
  resolveFolderPickerResult,
  validateDownloadDirValue,
} from "./queue.ts";

function makeController(handler) {
  const calls = [];
  const invoke = async (command, args) => {
    calls.push({ command, args });
    return handler(command, args);
  };
  let snapshot = null;
  const controller = new NativeQueueController(
    invoke,
    (next) => {
      snapshot = next;
    },
    60_000,
  );
  return {
    controller,
    calls,
    get snapshot() {
      return snapshot;
    },
  };
}

describe("download dir validation", () => {
  it("accepts empty (daemon current directory) and ordinary paths", () => {
    assert.deepEqual(validateDownloadDirValue(""), { ok: true, value: "" });
    assert.deepEqual(validateDownloadDirValue("/tmp/downloads"), {
      ok: true,
      value: "/tmp/downloads",
    });
    assert.deepEqual(validateDownloadDirValue("C:\\Downloads"), {
      ok: true,
      value: "C:\\Downloads",
    });
  });

  it("rejects NUL and over-long values without echoing the path", () => {
    assert.equal(validateDownloadDirValue("a\0b").ok, false);
    assert.equal(validateDownloadDirValue("x".repeat(MAX_DOWNLOAD_DIR_LENGTH + 1)).ok, false);
    assert.equal(validateDownloadDirValue("x".repeat(MAX_DOWNLOAD_DIR_LENGTH)).ok, true);
    assert.ok(!downloadDirErrorMessage("too-long").includes("x".repeat(10)));
  });

  it("measures length in UTF-8 bytes like the Rust client, not JS code units", () => {
    // "é" is 2 bytes in UTF-8; 2048 of them is exactly 4096 bytes.
    assert.equal(downloadDirByteLength("é".repeat(2048)), 4096);
    assert.equal(validateDownloadDirValue("é".repeat(2048)).ok, true);
    // 2049 × "é" is 4098 bytes: over the limit even though the JS string
    // length (2049) is well under 4096.
    assert.equal("é".repeat(2049).length, 2049);
    assert.equal(downloadDirByteLength("é".repeat(2049)), 4098);
    assert.equal(validateDownloadDirValue("é".repeat(2049)).ok, false);
    // Emoji is 4 bytes (surrogate pair in JS counts as length 2).
    assert.equal(downloadDirByteLength("😀".repeat(1024)), 4096);
    assert.equal(validateDownloadDirValue("😀".repeat(1024)).ok, true);
    assert.equal(validateDownloadDirValue("😀".repeat(1025)).ok, false);
    assert.equal(normalizePickedFolder("é".repeat(2049)).kind, "invalid");
    assert.equal(normalizePickedFolder("😀".repeat(1024)).kind, "picked");
  });

  it("reports the byte limit consistently (4096 bytes)", () => {
    assert.match(downloadDirErrorMessage("too-long"), /4096 bytes/);
  });

  it("never rejects a non-existent remote path locally", () => {
    // Existence is judged by the daemon on its own filesystem only.
    assert.equal(validateDownloadDirValue("/definitely/not/here-remote").ok, true);
  });
});

describe("download dir controller", () => {
  it("loads once and mirrors the saved value", async () => {
    const daemon = { dir: "/data/incoming" };
    const h = makeController((command) => {
      if (command === "start_managed_surge") return [];
      if (command === "get_default_download_dir") return daemon.dir;
      throw new Error(`unexpected: ${command}`);
    });
    try {
      assert.equal(await h.controller.startManaged(), true);
      await h.controller.loadDownloadDir();
      assert.equal(h.controller.state.downloadDir, "/data/incoming");
      assert.equal(h.controller.state.downloadDirLoading, false);
      assert.equal(h.controller.state.downloadDirError, null);
    } finally {
      h.controller.dispose();
    }
  });

  it("refuses save on manual connections without IPC", async () => {
    const h = makeController((command) => {
      if (command === "start_managed_surge") return [];
      throw new Error("must not call IPC on manual");
    });
    try {
      // Manual connect: fake a connected non-managed state via startManaged
      // then flip managed off to simulate a manual connection.
      assert.equal(await h.controller.startManaged(), true);
      h.controller.state.managed = false;
      h.controller.state.phase = "connected";
      const ok = await h.controller.setDownloadDir("", "/tmp/x");
      assert.equal(ok, false);
      assert.match(h.controller.state.downloadDirError ?? "", /bundled daemon/);
    } finally {
      h.controller.dispose();
    }
  });

  it("saves through PATCH with before/value and confirms the readback", async () => {
    const daemon = { dir: "/a" };
    const seen = [];
    const h = makeController((command, args) => {
      if (command === "start_managed_surge") return [];
      if (command === "get_default_download_dir") return daemon.dir;
      if (command === "set_default_download_dir") {
        seen.push({ ...args });
        assert.equal(args.before, "/a");
        assert.equal(args.value, "/b");
        daemon.dir = args.value;
        return daemon.dir;
      }
      throw new Error(`unexpected: ${command}`);
    });
    try {
      assert.equal(await h.controller.startManaged(), true);
      await h.controller.loadDownloadDir();
      const ok = await h.controller.setDownloadDir("/a", "/b");
      assert.equal(ok, true);
      assert.equal(h.controller.state.downloadDir, "/b");
      assert.deepEqual(seen, [{ before: "/a", value: "/b" }]);
    } finally {
      h.controller.dispose();
    }
  });

  it("409 conflict surfaces a reload message and never retries", async () => {
    const h = makeController((command) => {
      if (command === "start_managed_surge") return [];
      if (command === "get_default_download_dir") return "/a";
      if (command === "set_default_download_dir") throw "SettingsConflict";
      throw new Error(`unexpected: ${command}`);
    });
    try {
      assert.equal(await h.controller.startManaged(), true);
      await h.controller.loadDownloadDir();
      const ok = await h.controller.setDownloadDir("/a", "/b");
      assert.equal(ok, false);
      assert.match(h.controller.state.downloadDirError ?? "", /changed since it was loaded/);
      assert.equal(h.controller.state.downloadDir, "/a");
    } finally {
      h.controller.dispose();
    }
  });

  it("ambiguous outcome poisons settings writes until restart", async () => {
    let calls = 0;
    const h = makeController((command) => {
      if (command === "start_managed_surge") return [];
      if (command === "get_default_download_dir") return "/a";
      if (command === "set_default_download_dir") {
        calls += 1;
        throw "SettingsUnconfirmed";
      }
      throw new Error(`unexpected: ${command}`);
    });
    try {
      assert.equal(await h.controller.startManaged(), true);
      await h.controller.loadDownloadDir();
      assert.equal(await h.controller.setDownloadDir("/a", "/b"), false);
      assert.equal(h.controller.state.downloadDirUnconfirmed, true);
      // Second write is fenced without IPC.
      assert.equal(await h.controller.setDownloadDir("/a", "/c"), false);
      assert.equal(calls, 1);
    } finally {
      h.controller.dispose();
    }
  });

  it("disconnect clears the read value but connection loss never auto-writes", async () => {
    const daemon = { dir: "/a" };
    let writes = 0;
    const h = makeController((command) => {
      if (command === "start_managed_surge") return [];
      if (command === "disconnect_surge") return { ok: true };
      if (command === "get_default_download_dir") return daemon.dir;
      if (command === "set_default_download_dir") {
        writes += 1;
        return daemon.dir;
      }
      throw new Error(`unexpected: ${command}`);
    });
    try {
      assert.equal(await h.controller.startManaged(), true);
      await h.controller.loadDownloadDir();
      assert.equal(h.controller.state.downloadDir, "/a");
      await h.controller.disconnect();
      assert.equal(h.controller.state.downloadDir, null);
      assert.equal(writes, 0);
    } finally {
      h.controller.dispose();
    }
  });
});

describe("picker path handling (no shell, no disclosure)", () => {
  it("cancels safely: null/undefined/empty-array leave the draft untouched", () => {
    assert.deepEqual(normalizePickedFolder(null), { kind: "cancelled" });
    assert.deepEqual(normalizePickedFolder(undefined), { kind: "cancelled" });
    assert.deepEqual(normalizePickedFolder([]), { kind: "cancelled" });
  });

  it("accepts string and single-element array picks, validates shape", () => {
    assert.deepEqual(normalizePickedFolder("/data/incoming"), {
      kind: "picked",
      value: "/data/incoming",
    });
    assert.deepEqual(normalizePickedFolder(["/data/incoming"]), {
      kind: "picked",
      value: "/data/incoming",
    });
    assert.deepEqual(normalizePickedFolder("C:\\Downloads"), {
      kind: "picked",
      value: "C:\\Downloads",
    });
  });

  it("rejects empty-string picks and non-strings without echoing the path", () => {
    assert.deepEqual(normalizePickedFolder(""), {
      kind: "invalid",
      reason: "invalid-type",
    });
    const bad = normalizePickedFolder(42);
    assert.equal(bad.kind, "invalid");
    const nul = normalizePickedFolder("a\0b");
    assert.equal(nul.kind, "invalid");
    if (nul.kind === "invalid") {
      assert.ok(!downloadDirErrorMessage(nul.reason).includes("a\0b"));
    }
    const tooLong = normalizePickedFolder("x".repeat(MAX_DOWNLOAD_DIR_LENGTH + 1));
    assert.equal(tooLong.kind, "invalid");
  });

  it("never shells out: picker module only uses the dialog plugin", () => {
    const here = path.dirname(fileURLToPath(import.meta.url));
    const src = fs.readFileSync(path.join(here, "..", "App.svelte"), "utf8");
    assert.ok(!src.includes("Command.create") && !src.includes("child_process"));
    assert.ok(!src.includes("shell") || src.includes("never spawns a shell"));
  });
});

describe("App.svelte download folder section", () => {
  it("preserves the existing Settings design tokens and a11y wiring", () => {
    const here = path.dirname(fileURLToPath(import.meta.url));
    const src = fs.readFileSync(path.join(here, "..", "App.svelte"), "utf8");
    assert.ok(src.includes('aria-label="Default download folder"'), "section label");
    assert.ok(src.includes('id="download-dir"'), "input id");
    assert.ok(src.includes("handleDownloadDirSave"), "save handler");
    assert.ok(src.includes("handleDownloadDirBrowse"), "picker handler");
    assert.ok(src.includes("handleDownloadDirRetry"), "retry handler");
    assert.ok(src.includes("downloadDirCanSave"), "can-save derived");
    assert.ok(src.includes("downloadDirPickerDisabled"), "picker disabled derived");
    assert.ok(src.includes("download-dir-help download-dir-error"), "describedby wiring");
    // Same structural classes as the neighbouring settings sections.
    assert.ok(src.includes('class="add-panel" aria-label="Default download folder"'));
    assert.ok(src.includes('class="field-input"'));
    // Native picker via the Tauri dialog plugin; never a shell/command spawn.
    assert.ok(src.includes("@tauri-apps/plugin-dialog"), "dialog plugin import");
    assert.ok(src.includes("directory: true"), "folder-only picker");
    assert.ok(!src.includes("Command.create"), "no shell spawn");
  });

  it("picker is managed-only, cancellable, and keeps the typed fallback", () => {
    const here = path.dirname(fileURLToPath(import.meta.url));
    const src = fs.readFileSync(path.join(here, "..", "App.svelte"), "utf8");
    // Managed-only gate.
    assert.ok(src.includes("!isManaged ||"), "picker disabled when unmanaged");
    assert.ok(
      src.includes("Folder picker needs the bundled daemon connection") ||
        src.includes("remote daemon"),
      "manual/remote disabled explanation",
    );
    // Safe cancellation via the stale-aware coordinator.
    assert.ok(src.includes("resolveFolderPickerResult"), "coordinator routes settlement");
    assert.ok(src.includes('kind === "ignore"'), "cancel/stale leaves draft untouched");
    // Typed fallback retained: the text input stays and still drives Save.
    assert.ok(src.includes('placeholder="Empty means daemon current directory"'));
    assert.ok(src.includes("downloadDirDraft = settlement.value"), "fresh pick fills draft");
    assert.ok(src.includes("requires an explicit Save") || src.includes("requires Save"));
    // Offline/disabled: picker joins the same disabled fence as the input.
    assert.ok(src.includes("!isConnected"), "offline disables picker");
    assert.ok(src.includes("downloadDirSettingsBlocked"), "poison fence disables picker");
    // Picking busy state is announced.
    assert.ok(src.includes("downloadDirPicking"), "picking state");
    assert.ok(src.includes('aria-busy={downloadDirPicking ? "true" : undefined}'));
  });

  it("picker errors are announced without echoing the path", () => {
    const here = path.dirname(fileURLToPath(import.meta.url));
    const src = fs.readFileSync(path.join(here, "..", "App.svelte"), "utf8");
    assert.ok(src.includes("downloadDirPickerError"), "picker error state");
    assert.ok(src.includes("downloadDirPickerVisibleError"), "picker error gate");
    assert.ok(src.includes('role="alert"'), "error announced");
    assert.ok(src.includes('Browse'), "browse button label");
  });

  it("captures epoch and draft/revision before open and suppresses stale writes", () => {
    const here = path.dirname(fileURLToPath(import.meta.url));
    const src = fs.readFileSync(path.join(here, "..", "App.svelte"), "utf8");
    assert.ok(src.includes("connectionEpoch()"), "epoch captured");
    assert.ok(src.includes("downloadDirRevision"), "revision tracked");
    assert.ok(src.includes("isFolderPickerResultStale"), "stale failures suppressed");
    assert.ok(src.includes("sameController"), "controller swap is stale");
    assert.ok(src.includes("snapshot.phase"), "disconnect/reconnect is stale");
  });
});

describe("folder picker coordinator (stale-safe)", () => {
  const captured = { epoch: 7, draft: "/saved", revision: 3 };
  const fresh = (over = {}) => ({
    epoch: 7,
    draft: "/saved",
    revision: 3,
    connected: true,
    sameController: true,
    ...over,
  });

  it("applies a fresh pick", () => {
    const out = resolveFolderPickerResult(
      captured,
      fresh(),
      normalizePickedFolder("/data/new"),
    );
    assert.deepEqual(out, { kind: "apply", value: "/data/new" });
  });

  it("leaves a fresh cancellation untouched without staleness", () => {
    const out = resolveFolderPickerResult(captured, fresh(), { kind: "cancelled" });
    assert.deepEqual(out, { kind: "ignore", stale: false });
  });

  it("rejects a pick when newer text was typed during the dialog", () => {
    const out = resolveFolderPickerResult(
      captured,
      fresh({ draft: "/saved + typing", revision: 4 }),
      normalizePickedFolder("/data/new"),
    );
    assert.deepEqual(out, { kind: "ignore", stale: true });
  });

  it("treats type-then-revert as stale via the revision counter", () => {
    const out = resolveFolderPickerResult(
      captured,
      fresh({ draft: "/saved", revision: 4 }),
      normalizePickedFolder("/data/new"),
    );
    assert.deepEqual(out, { kind: "ignore", stale: true });
  });

  it("rejects results across a connection epoch change / disconnect / controller swap", () => {
    assert.deepEqual(
      resolveFolderPickerResult(
        captured,
        fresh({ epoch: 8 }),
        normalizePickedFolder("/data/new"),
      ),
      { kind: "ignore", stale: true },
    );
    assert.deepEqual(
      resolveFolderPickerResult(
        captured,
        fresh({ connected: false }),
        normalizePickedFolder("/data/new"),
      ),
      { kind: "ignore", stale: true },
    );
    assert.deepEqual(
      resolveFolderPickerResult(
        captured,
        fresh({ sameController: false }),
        normalizePickedFolder("/data/new"),
      ),
      { kind: "ignore", stale: true },
    );
    assert.equal(
      isFolderPickerResultStale(captured, fresh({ epoch: 8 })),
      true,
    );
  });

  it("suppresses stale validation failures instead of showing an error", () => {
    const staleInvalid = resolveFolderPickerResult(
      captured,
      fresh({ draft: "typed meanwhile", revision: 4 }),
      normalizePickedFolder("x".repeat(MAX_DOWNLOAD_DIR_LENGTH + 1)),
    );
    assert.deepEqual(staleInvalid, { kind: "ignore", stale: true });
    const freshInvalid = resolveFolderPickerResult(
      captured,
      fresh(),
      normalizePickedFolder("x".repeat(MAX_DOWNLOAD_DIR_LENGTH + 1)),
    );
    assert.equal(freshInvalid.kind, "invalid");
    if (freshInvalid.kind === "invalid") {
      assert.ok(!downloadDirErrorMessage(freshInvalid.reason).includes("x".repeat(10)));
    }
  });

  it("suppresses a stale dialog-open throw instead of showing an error", () => {
    // The UI checks this before writing "could not be opened".
    assert.equal(
      isFolderPickerResultStale(
        captured,
        fresh({ draft: "typed meanwhile", revision: 4 }),
      ),
      true,
    );
    assert.equal(isFolderPickerResultStale(captured, fresh()), false);
  });

  it("defers the dialog: typing or reconnecting while open drops the late pick", async () => {
    // Simulate `await dialog.open(...)` with a controllable deferred.
    let resolveOpen;
    const openPromise = new Promise((resolve) => {
      resolveOpen = resolve;
    });
    const before = { epoch: 7, draft: "/saved", revision: 3 };
    const dialogTask = (async () => {
      const raw = await openPromise;
      return resolveFolderPickerResult(
        before,
        {
          epoch: currentEpoch,
          draft: currentDraft,
          revision: currentRevision,
          connected: currentConnected,
          sameController: true,
        },
        normalizePickedFolder(raw),
      );
    })();
    // Case A: user types while the native dialog is open.
    let currentEpoch = 7;
    let currentDraft = "/saved + typing";
    let currentRevision = 4;
    let currentConnected = true;
    resolveOpen("/data/new");
    assert.deepEqual(await dialogTask, { kind: "ignore", stale: true });

    // Case B: no edits and no reconnect — the same deferred flow applies.
    let resolveOpen2;
    const openPromise2 = new Promise((resolve) => {
      resolveOpen2 = resolve;
    });
    const dialogTask2 = (async () => {
      const raw = await openPromise2;
      return resolveFolderPickerResult(
        before,
        {
          epoch: 7,
          draft: "/saved",
          revision: 3,
          connected: true,
          sameController: true,
        },
        normalizePickedFolder(raw),
      );
    })();
    resolveOpen2("/data/new");
    assert.deepEqual(await dialogTask2, { kind: "apply", value: "/data/new" });

    // Case C: reconnect while open — epoch moved even though text is same.
    let resolveOpen3;
    const openPromise3 = new Promise((resolve) => {
      resolveOpen3 = resolve;
    });
    const dialogTask3 = (async () => {
      const raw = await openPromise3;
      return resolveFolderPickerResult(
        before,
        { epoch: 8, draft: "/saved", revision: 3, connected: true, sameController: true },
        normalizePickedFolder(raw),
      );
    })();
    resolveOpen3("/data/new");
    assert.deepEqual(await dialogTask3, { kind: "ignore", stale: true });

    // Case D: stale cancellation leaves the newer draft untouched.
    const staleCancel = resolveFolderPickerResult(
      before,
      { epoch: 7, draft: "typed meanwhile", revision: 4, connected: true, sameController: true },
      normalizePickedFolder(null),
    );
    assert.deepEqual(staleCancel, { kind: "ignore", stale: true });
  });

  it("is explicit-save-only: a pick never writes to the daemon by itself", async () => {
    const daemon = { dir: "/a" };
    const h = makeController((command, args) => {
      if (command === "start_managed_surge") return [];
      if (command === "get_default_download_dir") return daemon.dir;
      if (command === "set_default_download_dir") {
        daemon.dir = args.value;
        return daemon.dir;
      }
      throw new Error(`unexpected: ${command}`);
    });
    try {
      assert.equal(await h.controller.startManaged(), true);
      await h.controller.loadDownloadDir();
      const applied = resolveFolderPickerResult(
        { epoch: h.controller.connectionEpoch(), draft: "/a", revision: 0 },
        {
          epoch: h.controller.connectionEpoch(),
          draft: "/a",
          revision: 0,
          connected: true,
          sameController: true,
        },
        normalizePickedFolder("/b"),
      );
      assert.deepEqual(applied, { kind: "apply", value: "/b" });
      // Applying only yields a draft value: no IPC happened.
      assert.ok(!h.calls.some((c) => c.command === "set_default_download_dir"));
      assert.equal(daemon.dir, "/a");
      // Only an explicit save writes.
      assert.equal(await h.controller.setDownloadDir("/a", "/b"), true);
      assert.equal(daemon.dir, "/b");
      assert.ok(h.calls.some((c) => c.command === "set_default_download_dir"));
    } finally {
      h.controller.dispose();
    }
  });
});
