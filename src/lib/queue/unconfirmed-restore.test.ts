import { describe, it } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  buildUnconfirmedRestoreEntries,
  focusRestoreStep,
  restoreUnconfirmedToDraft,
  type FocusableTarget,
  type RestoreFocusStep,
  type RestoreFocusTargets,
  type UnconfirmedRestoreEntry,
  type UnconfirmedRestoreInput,
  type UnconfirmedRestoreOutcome,
} from "./unconfirmed-restore.ts";

const here = path.dirname(fileURLToPath(import.meta.url));
const appSrc = fs.readFileSync(path.join(here, "..", "App.svelte"), "utf8");

interface RestoreHandlerContext {
  addUrl: string;
  unconfirmedLines: string[];
  unconfirmedRestoreEntries: UnconfirmedRestoreEntry[];
  confirmUnconfirmedRestore: boolean;
  addBusy: boolean;
  unconfirmedCount: number;
  tick: () => Promise<void>;
  restoreUnconfirmedToDraft: (input: UnconfirmedRestoreInput) => UnconfirmedRestoreOutcome;
  focusRestoreStep: (step: RestoreFocusStep, targets: RestoreFocusTargets) => void;
  restoreTriggerButton: FocusableTarget;
  cancelRestoreButton: FocusableTarget;
  addUrlInput: FocusableTarget;
  controller: { addBatch: () => never };
  handleAdd: () => void;
}

type CompiledAsyncHandler = (ctx: RestoreHandlerContext) => Promise<void>;

function scanBalanced(src: string, openIndex: number, open: string, close: string): number {
  let depth = 0;
  let quote: string | null = null;
  for (let i = openIndex; i < src.length; i++) {
    const ch = src[i];
    if (quote !== null) {
      if (ch === "\\") {
        i += 1;
        continue;
      }
      if (ch === quote) quote = null;
      continue;
    }
    if (ch === '"' || ch === "'" || ch === "`") {
      quote = ch;
      continue;
    }
    if (ch === "/" && src[i + 1] === "/") {
      while (i < src.length && src[i] !== "\n") i += 1;
      continue;
    }
    if (ch === open) depth += 1;
    else if (ch === close) {
      depth -= 1;
      if (depth === 0) return i;
    }
  }
  throw new Error(`unbalanced ${open}${close} block in App.svelte`);
}

function extractFunctionBody(name: string): string {
  const match = new RegExp(`(?:async\\s+)?function\\s+${name}\\s*\\(`).exec(appSrc);
  assert.ok(match, `missing ${name} in App.svelte`);
  const paren = appSrc.indexOf("(", match.index);
  const parenClose = scanBalanced(appSrc, paren, "(", ")");
  const brace = appSrc.indexOf("{", parenClose);
  const close = scanBalanced(appSrc, brace, "{", "}");
  return appSrc.slice(brace + 1, close);
}

function compileAsyncHandler(name: string): CompiledAsyncHandler {
  const compiled = new Function(
    "ctx",
    `with (ctx) { return (async () => { ${extractFunctionBody(name)} })(); }`,
  );
  return async (ctx: RestoreHandlerContext): Promise<void> => {
    await compiled.call(undefined, ctx);
  };
}

function focusable(name: string, calls: string[]): FocusableTarget {
  return {
    focus(): void {
      calls.push(name);
    },
  };
}

describe("confirmed unconfirmed restore helper", () => {
  it("requires confirmation and no active add before editing the draft", () => {
    const draft = "https://draft.example/keep.bin";
    const unconfirmed = ["https://example.com/maybe.bin?signature=secret"];
    const unconfirmedResult = restoreUnconfirmedToDraft({
      draft,
      unconfirmed,
      confirmed: false,
      busy: false,
    });
    assert.equal(unconfirmedResult.applied, false);
    assert.equal(unconfirmedResult.draft, draft);
    assert.deepEqual(unconfirmedResult.remaining, unconfirmed);

    const busyResult = restoreUnconfirmedToDraft({
      draft,
      unconfirmed,
      confirmed: true,
      busy: true,
    });
    assert.equal(busyResult.applied, false);
    assert.equal(busyResult.draft, draft);
    assert.deepEqual(busyResult.remaining, unconfirmed);
  });

  it("preserves the draft and does not duplicate an already-present link", () => {
    const existing = "  https://draft.example/keep.bin\nhttps://example.com/maybe.bin";
    const result = restoreUnconfirmedToDraft({
      draft: existing,
      unconfirmed: [
        "https://example.com/maybe.bin",
        "https://example.com/new.bin?signature=secret",
        "https://example.com/new.bin?signature=secret",
      ],
      confirmed: true,
      busy: false,
    });
    assert.equal(result.applied, true);
    assert.equal(
      result.draft,
      "  https://draft.example/keep.bin\nhttps://example.com/maybe.bin\nhttps://example.com/new.bin?signature=secret",
    );
    assert.deepEqual(result.remaining, []);
    assert.equal(
      restoreUnconfirmedToDraft({
        draft: result.draft,
        unconfirmed: result.remaining,
        confirmed: true,
        busy: false,
      }).draft,
      result.draft,
    );
  });
});

describe("cross-batch unconfirmed restore ordering", () => {
  const a1 = "https://example.com/a1.bin?signature=a1-secret";
  const b1 = "https://example.com/b1.bin?signature=b1-secret";
  const a2 = "https://example.com/a2.bin?signature=a2-secret";
  const b2 = "https://example.com/b2.bin?signature=b2-secret";

  function crossBatchEntries(): UnconfirmedRestoreEntry[] {
    return [
      ...buildUnconfirmedRestoreEntries([
        { line: a1, kind: "ambiguous" },
        { line: b1, kind: "recoverable" },
      ]),
      ...buildUnconfirmedRestoreEntries([
        { line: a2, kind: "ambiguous" },
        { line: b2, kind: "recoverable" },
      ]),
    ];
  }

  it("keeps earlier batch ahead of later batch when its anchor was deleted", () => {
    const result = restoreUnconfirmedToDraft({
      draft: `keep\n${b2}`,
      unconfirmed: [a1, a2],
      entries: crossBatchEntries(),
      confirmed: true,
      busy: false,
    });
    assert.equal(result.draft, `keep\n${a1}\n${a2}\n${b2}`);
    assert.ok(!result.draft.includes(b1));
  });

  it("keeps input order when no anchors survive", () => {
    const result = restoreUnconfirmedToDraft({
      draft: "keep",
      unconfirmed: [a1, a2],
      entries: crossBatchEntries(),
      confirmed: true,
      busy: false,
    });
    assert.equal(result.draft, `keep\n${a1}\n${a2}`);
    assert.ok(!result.draft.includes(b1));
    assert.ok(!result.draft.includes(b2));
  });

  it("places an earlier missing group ahead of a later restored group and its user tail", () => {
    const result = restoreUnconfirmedToDraft({
      draft: `keep\n${b2}\nuser-tail`,
      unconfirmed: [a1, a2],
      entries: crossBatchEntries(),
      confirmed: true,
      busy: false,
    });
    assert.equal(result.draft, `keep\n${a1}\n${a2}\n${b2}\nuser-tail`);
    assert.ok(!result.draft.includes(b1));
  });

  it("does not treat an edited tail as an anchor or overwrite it", () => {
    const withEditedFirst = restoreUnconfirmedToDraft({
      draft: `keep\n${b1}-edited\n${b2}`,
      unconfirmed: [a1, a2],
      entries: crossBatchEntries(),
      confirmed: true,
      busy: false,
    });
    assert.equal(withEditedFirst.draft, `keep\n${b1}-edited\n${a1}\n${a2}\n${b2}`);

    const withEditedSecond = restoreUnconfirmedToDraft({
      draft: `keep\n${b2}-edited`,
      unconfirmed: [a1, a2],
      entries: crossBatchEntries(),
      confirmed: true,
      busy: false,
    });
    assert.equal(withEditedSecond.draft, `keep\n${b2}-edited\n${a1}\n${a2}`);
    assert.ok(!withEditedSecond.draft.includes(b1));
    const editedLines = withEditedSecond.draft.split("\n");
    assert.ok(editedLines.includes(`${b2}-edited`), "edited line is preserved");
    assert.ok(!editedLines.includes(b2), "original B2 line is not resurrected");
  });

  it("retains same-batch A/B anchors and avoids duplicate lines", () => {
    const entries = crossBatchEntries();
    const bothAnchors = restoreUnconfirmedToDraft({
      draft: `newer\n${b1}\n${b2}`,
      unconfirmed: [a1, a2],
      entries,
      confirmed: true,
      busy: false,
    });
    assert.equal(bothAnchors.draft, `newer\n${a1}\n${b1}\n${a2}\n${b2}`);

    const earlierAnchorOnly = restoreUnconfirmedToDraft({
      draft: b1,
      unconfirmed: [a1, a2],
      entries,
      confirmed: true,
      busy: false,
    });
    assert.equal(earlierAnchorOnly.draft, `${a1}\n${b1}\n${a2}`);

    const repeated = restoreUnconfirmedToDraft({
      draft: bothAnchors.draft,
      unconfirmed: [a1, a2],
      entries,
      confirmed: true,
      busy: false,
    });
    assert.equal(repeated.draft, bothAnchors.draft);
  });

  it("preserves user-rearranged anchor order deterministically", () => {
    const result = restoreUnconfirmedToDraft({
      draft: `${b2}\n${b1}`,
      unconfirmed: [a1, a2],
      entries: crossBatchEntries(),
      confirmed: true,
      busy: false,
    });
    assert.equal(result.draft, `${a2}\n${b2}\n${a1}\n${b1}`);
  });
});

describe("restore warning focus behavior", () => {
  it("focuses Cancel on open, returns to trigger on cancel, and editor on confirm", () => {
    const calls: string[] = [];
    const targets = {
      trigger: focusable("trigger", calls),
      cancel: focusable("cancel", calls),
      editor: focusable("editor", calls),
    };
    focusRestoreStep("open", targets);
    focusRestoreStep("cancel", targets);
    focusRestoreStep("confirmed", targets);
    assert.deepEqual(calls, ["cancel", "trigger", "editor"]);
  });

  it("executes begin/confirm/cancel handlers with real focus and no submission", async () => {
    const focusCalls: string[] = [];
    const submitCalls: string[] = [];
    const ctx: RestoreHandlerContext = {
      addUrl: "https://draft.example/keep.bin",
      unconfirmedLines: [
        "https://example.com/maybe.bin?signature=secret",
        "https://example.com/other.bin?signature=secret-2",
      ],
      unconfirmedRestoreEntries: [
        {
          line: "https://example.com/maybe.bin?signature=secret",
          laterLines: [],
        },
        {
          line: "https://example.com/other.bin?signature=secret-2",
          laterLines: [],
        },
      ],
      confirmUnconfirmedRestore: false,
      addBusy: false,
      unconfirmedCount: 2,
      tick: () => Promise.resolve(),
      restoreUnconfirmedToDraft,
      focusRestoreStep,
      restoreTriggerButton: focusable("trigger", focusCalls),
      cancelRestoreButton: focusable("cancel", focusCalls),
      addUrlInput: focusable("editor", focusCalls),
      controller: {
        addBatch() {
          submitCalls.push("addBatch");
          throw new Error("restore must never submit");
        },
      },
      handleAdd() {
        submitCalls.push("handleAdd");
      },
    };
    const begin = compileAsyncHandler("beginUnconfirmedRestore");
    const restore = compileAsyncHandler("restoreUnconfirmed");
    const cancel = compileAsyncHandler("cancelUnconfirmedRestore");

    await restore(ctx);
    assert.equal(ctx.addUrl, "https://draft.example/keep.bin");
    assert.equal(ctx.confirmUnconfirmedRestore, false);
    assert.equal(ctx.unconfirmedCount, 2);
    assert.deepEqual(focusCalls, []);
    assert.deepEqual(submitCalls, []);

    await begin(ctx);
    assert.equal(ctx.confirmUnconfirmedRestore, true);
    assert.deepEqual(focusCalls, ["cancel"]);
    assert.equal(ctx.addUrl, "https://draft.example/keep.bin");

    await cancel(ctx);
    await Promise.resolve();
    assert.equal(ctx.confirmUnconfirmedRestore, false);
    assert.deepEqual(focusCalls, ["cancel", "trigger"]);
    assert.equal(ctx.unconfirmedCount, 2);
    assert.deepEqual(ctx.unconfirmedRestoreEntries, [
      {
        line: "https://example.com/maybe.bin?signature=secret",
        laterLines: [],
      },
      {
        line: "https://example.com/other.bin?signature=secret-2",
        laterLines: [],
      },
    ]);

    ctx.addBusy = true;
    ctx.confirmUnconfirmedRestore = true;
    await restore(ctx);
    assert.equal(ctx.addUrl, "https://draft.example/keep.bin");
    assert.equal(ctx.unconfirmedCount, 2);
    assert.deepEqual(focusCalls, ["cancel", "trigger"]);

    ctx.addBusy = false;
    ctx.confirmUnconfirmedRestore = true;
    await restore(ctx);
    assert.equal(
      ctx.addUrl,
      "https://draft.example/keep.bin\nhttps://example.com/maybe.bin?signature=secret\nhttps://example.com/other.bin?signature=secret-2",
    );
    assert.deepEqual(ctx.unconfirmedLines, []);
    assert.deepEqual(ctx.unconfirmedRestoreEntries, []);
    assert.equal(ctx.unconfirmedCount, 0);
    assert.equal(ctx.confirmUnconfirmedRestore, false);
    assert.deepEqual(focusCalls, ["cancel", "trigger", "editor"]);
    assert.deepEqual(submitCalls, [], "restore only edits the draft, never submits");
  });

  it("keeps ordered metadata through cancel and busy and restores only on explicit confirm", async () => {
    const uncertain = "https://example.com/a.bin?signature=a-secret";
    const tail = "https://example.com/b.bin?signature=b-secret";
    const focusCalls: string[] = [];
    const submitCalls: string[] = [];
    const entries: UnconfirmedRestoreEntry[] = [{ line: uncertain, laterLines: [tail] }];
    const ctx: RestoreHandlerContext = {
      addUrl: tail,
      unconfirmedLines: [uncertain],
      unconfirmedRestoreEntries: entries,
      confirmUnconfirmedRestore: false,
      addBusy: false,
      unconfirmedCount: 1,
      tick: () => Promise.resolve(),
      restoreUnconfirmedToDraft,
      focusRestoreStep,
      restoreTriggerButton: focusable("trigger", focusCalls),
      cancelRestoreButton: focusable("cancel", focusCalls),
      addUrlInput: focusable("editor", focusCalls),
      controller: {
        addBatch() {
          submitCalls.push("addBatch");
          throw new Error("restore must never submit");
        },
      },
      handleAdd() {
        submitCalls.push("handleAdd");
      },
    };
    const begin = compileAsyncHandler("beginUnconfirmedRestore");
    const restore = compileAsyncHandler("restoreUnconfirmed");
    const cancel = compileAsyncHandler("cancelUnconfirmedRestore");

    await restore(ctx);
    assert.equal(ctx.addUrl, tail);
    assert.deepEqual(ctx.unconfirmedLines, [uncertain]);
    assert.deepEqual(ctx.unconfirmedRestoreEntries, entries);

    await begin(ctx);
    assert.equal(ctx.confirmUnconfirmedRestore, true);
    assert.equal(ctx.addUrl, tail);
    await cancel(ctx);
    await Promise.resolve();
    assert.equal(ctx.confirmUnconfirmedRestore, false);
    assert.equal(ctx.addUrl, tail);
    assert.deepEqual(ctx.unconfirmedLines, [uncertain]);
    assert.deepEqual(ctx.unconfirmedRestoreEntries, entries);

    ctx.addBusy = true;
    ctx.confirmUnconfirmedRestore = true;
    await restore(ctx);
    assert.equal(ctx.addUrl, tail);
    assert.deepEqual(ctx.unconfirmedLines, [uncertain]);
    assert.deepEqual(ctx.unconfirmedRestoreEntries, entries);

    ctx.addBusy = false;
    await restore(ctx);
    assert.equal(ctx.addUrl, `${uncertain}\n${tail}`);
    assert.deepEqual(ctx.unconfirmedLines, []);
    assert.deepEqual(ctx.unconfirmedRestoreEntries, []);
    assert.equal(ctx.unconfirmedCount, 0);
    assert.equal(ctx.confirmUnconfirmedRestore, false);
    assert.deepEqual(focusCalls, ["cancel", "trigger", "editor"]);
    assert.deepEqual(submitCalls, []);
  });
});

describe("App.svelte unconfirmed restore wiring", () => {
  it("uses private session state, explicit warning/confirmation controls, and focus refs", () => {
    assert.match(appSrc, /\blet unconfirmedLines: string\[\] = \[\];/);
    assert.doesNotMatch(appSrc, /\blet unconfirmedLines = \$state/);
    assert.match(appSrc, /import \{\s*focusRestoreStep,\s*restoreUnconfirmedToDraft,\s*\} from "\.\/queue\/unconfirmed-restore";/);
    assert.match(appSrc, /bind:this=\{addUrlInput\}/);
    assert.match(appSrc, /bind:this=\{restoreTriggerButton\}/);
    assert.match(appSrc, /bind:this=\{cancelRestoreButton\}/);
    assert.match(appSrc, /onclick=\{beginUnconfirmedRestore\}>Restore unconfirmed links<\/button>/);
    assert.match(appSrc, /onclick=\{restoreUnconfirmed\}>Confirm restore<\/button>/);
    assert.match(appSrc, /onclick=\{cancelUnconfirmedRestore\}>Cancel<\/button>/);
    assert.match(appSrc, /restoring can lead to duplicates\. Restoring only places the links in the editor; it does not submit them\./);
    const restoreBody = extractFunctionBody("restoreUnconfirmed");
    assert.ok(
      !/\bcontroller\?\.|\baddBatch\s*\(|\bhandleAdd\s*\(/.test(restoreBody),
      "restore must only edit the draft and never submit",
    );
  });

  it("keeps the batch ambiguous warning neutral so it stays true after restore", () => {
    const warningAt = appSrc.indexOf("{#if !batch.running && batchHasAmbiguous}");
    assert.ok(warningAt > -1, "batch ambiguous warning must keep its condition");
    const warningSrc = appSrc.slice(warningAt, appSrc.indexOf("</p>", warningAt));
    assert.ok(
      warningSrc.includes(
        "Unconfirmed requests may already be in the daemon queue. Check the queue before resending.",
      ),
      "warning must use neutral copy that remains true before and after restore",
    );
    assert.ok(
      !warningSrc.includes("Unconfirmed links are kept separately and are not retried."),
      "warning must not imply links are still held separately after restore",
    );
    assert.ok(
      !warningSrc.includes("kept separately"),
      "warning must not claim links are kept separately",
    );
  });
});
