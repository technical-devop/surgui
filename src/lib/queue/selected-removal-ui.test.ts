// @ts-nocheck — exercised at runtime by node --test (type stripping).
// Selected removal UI wiring: actual helper contract plus production source
// guards. Node cannot mount .svelte; browser proof runs separately in CI.
import { describe, it } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  captureSelectedRemovalTargets,
  toggleSelectedRemoval,
} from "./selected-removal.ts";

const here = path.dirname(fileURLToPath(import.meta.url));
const queueSrc = fs.readFileSync(path.join(here, "..", "QueueScreen.svelte"), "utf8");
const appSrc = fs.readFileSync(path.join(here, "..", "App.svelte"), "utf8");

const TOKEN_A = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
const TOKEN_B = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb";
const CONNECTION = 7;

function row(id, incarnation) {
  return {
    id,
    name: `${id}.iso`,
    status: "queued",
    bytesDone: 0,
    bytesTotal: 10,
    speedBps: 0,
    addedAt: 100,
    incarnation,
  };
}

function section(src, startMarker, endMarker) {
  const start = src.indexOf(startMarker);
  const end = src.indexOf(endMarker, start);
  assert.ok(start !== -1 && end !== -1, `missing section ${startMarker}`);
  return src.slice(start, end);
}

describe("selected removal UI wiring", () => {
  it("captures immutable removal targets and fails closed on replacement or new connection", () => {
    const selected = row("rec-a", TOKEN_A);
    let checked = toggleSelectedRemoval(new Map(), selected, true, CONNECTION);
    assert.deepEqual(captureSelectedRemovalTargets(checked, [{ ...selected }], CONNECTION), [
      { id: "rec-a", incarnation: TOKEN_A, connectionKey: CONNECTION },
    ]);
    assert.deepEqual(
      captureSelectedRemovalTargets(checked, [row("rec-a", TOKEN_B)], CONNECTION),
      [],
      "same-ID replacement must not retarget the captured selection",
    );
    assert.deepEqual(
      captureSelectedRemovalTargets(checked, [selected], CONNECTION + 1),
      [],
      "connection change must not reuse captured identity",
    );
    assert.deepEqual(
      captureSelectedRemovalTargets(checked, [selected, { ...selected }], CONNECTION),
      [],
      "duplicate visible IDs make the captured row ambiguous",
    );
  });

  it("keeps removal identity separate and captures/prunes/clears only for its scope", () => {
    assert.ok(queueSrc.includes("let checkedRemovals = $state<Map<string, SelectedRemovalTarget>>(new Map())"));
    assert.ok(queueSrc.includes("toggleSelectedRemoval(checkedRemovals"));
    assert.ok(queueSrc.includes("captureSelectedRemovalTargets(checkedRemovals, filtered"));
    assert.ok(queueSrc.includes("pruneCheckedRemovals(checkedRemovals, next"));
    assert.ok(queueSrc.includes("checkedRemovals = new Map()"));
    assert.ok(queueSrc.includes("checkedRemovals = pruneCheckedRemovals(checkedRemovals, rows)"));
    assert.ok(!queueSrc.includes("checkedRemovals = toggleSelectedGeneration"));
  });

  it("freezes targets only when Remove is pressed and hands off only on confirm", () => {
    assert.ok(queueSrc.includes("Object.freeze("));
    assert.ok(queueSrc.includes("pendingSelectedRemoval = { targets: frozenTargets, connectionKey: key }"));
    assert.ok(queueSrc.includes("onRetireSelected(pending.targets)"));
    const openBody = section(queueSrc, "function openSelectedRemoval()", "function cancelSelectedRemoval()");
    assert.ok(!openBody.includes("onRetireSelected("), "opening confirmation must not send IPC");
    assert.ok(!openBody.includes("controller."), "opening confirmation must not reach IPC");
    assert.ok(openBody.includes("checkedRemovalTargets.length !== checkedCount"));
    const confirmBody = section(queueSrc, "function confirmSelectedRemoval()", "function dismissSelectedRetireResults()");
    assert.ok(confirmBody.includes("pendingSelectedRemovalIsCurrent(pending)"));
    assert.ok(confirmBody.includes("onRetireSelected(pending.targets)"));
    assert.ok(confirmBody.includes("pendingSelectedRemoval = null"));
    assert.ok(confirmBody.includes("queue-selected-retire-results"));
  });

  it("wires App native-connected only to retireSelected/dismissSelectedRetire without refresh/delete", () => {
    assert.ok(appSrc.includes('import type { SelectedRemovalTarget } from "./queue/selected-removal"'));
    assert.ok(appSrc.includes("selectedRetire={snapshot.selectedRetire ?? null}"));
    assert.ok(appSrc.includes("onRetireSelected={handleNativeRetireSelected}"));
    assert.ok(appSrc.includes("onDismissSelectedRetire={handleDismissSelectedRetire}"));
    const retireBody = section(appSrc, "function handleNativeRetireSelected", "function handleDismissSelectedRetire");
    assert.ok(retireBody.includes("if (!isTauri || !isConnected || !controller) return;"));
    assert.ok(retireBody.includes("void controller.retireSelected(targets);"));
    assert.ok(!/\.refresh\(|refreshQueue|startRefresh/.test(retireBody));
    assert.ok(!/delete|purge/i.test(retireBody));
    const dismissBody = section(appSrc, "function handleDismissSelectedRetire", "function handleBulkControl");
    assert.ok(dismissBody.includes("controller.dismissSelectedRetire();"));
  });

  it("shows scoped ordinal outcomes and accessible confirmation with honest disabled copy", () => {
    assert.ok(queueSrc.includes("REQUESTED — acknowledgement only, not confirmation the record was removed"));
    assert.ok(queueSrc.includes("Unconfirmed — may already have happened; do not retry automatically"));
    assert.ok(queueSrc.includes("Not attempted — no request was sent for this captured record"));
    assert.ok(queueSrc.includes("Request {result.index + 1} — {selectedRetireStatusLabel(result.status)}"));
    assert.ok(queueSrc.includes('Confirm remove ${pendingRemoval.targets.length}'));
    assert.ok(queueSrc.includes("downloaded files are kept"));
    assert.ok(queueSrc.includes("Previous connection selected removal results"));
    assert.ok(queueSrc.includes("Dismiss selected removal results"));
    assert.ok(queueSrc.includes("Selected Remove applies to up to 100 visible selected records at a time."));
    assert.ok(queueSrc.includes("Selected Remove requires a complete supported immutable record identity for every visible selected row."));
    assert.ok(queueSrc.includes("queue-selected-remove-confirm"));
    assert.ok(queueSrc.includes("queue-selected-remove-cancel"));
    assert.ok(queueSrc.includes("queue-remove-selected"));
    assert.ok(queueSrc.includes("aria-label={`Remove ${checkedCount} selected downloads`}"));
    assert.ok(queueSrc.includes("selectedRemoveDisabled"));
  });
});
