// @ts-nocheck — exercised at runtime by node --test (type stripping).
// Queue multi-select presentation: pure helper behavior + production source
// guards. No DOM mount; node --test cannot import .svelte, so the component
// surface is asserted via source text (same pattern as view-tabs.test.ts).
import { describe, it } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  isAllVisibleChecked,
  isSomeVisibleChecked,
  pruneCheckedIds,
  visibleCheckedIds,
  withCheckedToggled,
  withSelectAllToggled,
} from "./queue.ts";
import { NativeQueueController } from "./native-controller.ts";
import { queueRowInspectLabel, visibleRequestOrdinals } from "./selected-pause.ts";

const here = path.dirname(fileURLToPath(import.meta.url));
const queueSrc = fs.readFileSync(path.join(here, "..", "QueueScreen.svelte"), "utf8");
const appSrc = fs.readFileSync(path.join(here, "..", "App.svelte"), "utf8");
const controllerSrc = fs.readFileSync(path.join(here, "native-controller.ts"), "utf8");

// Narrow extraction: the exact <section class="select-bar">…</section> block.
// A fixed 6000-char slice from "select-bar" runs ~2608 chars into the
// unrelated daemon-wide bulk bar and makes onBulkControl/setStatus guards
// fail deterministically. Source-string guards only (no DOM mount).
function selectBarSection(src) {
  const start = src.indexOf('<section class="select-bar"');
  assert.ok(start !== -1, "missing select-bar section");
  const end = src.indexOf("</section>", start);
  assert.ok(end !== -1, "unterminated select-bar section");
  return src.slice(start, end + "</section>".length);
}

describe("selection helpers: pure set behavior", () => {
  it("prunes ids for removed records but keeps hidden-by-filter ids", () => {
    const checked = new Set(["a", "b", "gone"]);
    const pruned = pruneCheckedIds(checked, ["a", "b", "c"]);
    assert.deepEqual([...pruned].sort(), ["a", "b"]);
    assert.ok(!pruned.has("gone"), "removed records must not survive");
  });

  it("toggles one id without touching the rest", () => {
    const base = new Set(["a"]);
    assert.deepEqual([...withCheckedToggled(base, "b", true)].sort(), ["a", "b"]);
    assert.deepEqual([...withCheckedToggled(base, "a", false)], []);
    assert.deepEqual([...base], ["a"], "input set must not be mutated");
  });

  it("select-all adds/removes only the visible ids", () => {
    const base = new Set(["hidden"]);
    const added = withSelectAllToggled(base, ["x", "y"], true);
    assert.deepEqual([...added].sort(), ["hidden", "x", "y"]);
    const removed = withSelectAllToggled(added, ["x", "y"], false);
    assert.deepEqual([...removed], ["hidden"], "hidden ids survive deselect-all");
  });

  it("reports visible scope honestly", () => {
    const checked = new Set(["a", "hidden"]);
    assert.deepEqual(visibleCheckedIds(checked, ["a", "b"]), ["a"]);
    assert.equal(isAllVisibleChecked(checked, ["a", "b"]), false);
    assert.equal(isAllVisibleChecked(new Set(["a", "b"]), ["a", "b"]), true);
    assert.equal(isAllVisibleChecked(new Set(["a"]), []), false, "empty filter never reads as all-checked");
    assert.equal(isSomeVisibleChecked(checked, ["a", "b"]), true);
    assert.equal(isSomeVisibleChecked(new Set(["hidden"]), ["a", "b"]), false);
  });

  it("models local sample removal: dropped id pruned, hidden-but-live ids kept", () => {
    // Pure-helper composition of removeRow (Cancel/Clear): rows minus the
    // removed id, then prune. No DOM mount; exercises the same helpers the
    // component calls so hidden counts stay honest.
    const checked = new Set(["gone", "visible-live", "hidden-live"]);
    const rowsAfter = ["visible-live", "hidden-live", "other"];
    const pruned = pruneCheckedIds(checked, rowsAfter);
    assert.ok(!pruned.has("gone"), "locally removed row must not survive in checked");
    assert.ok(pruned.has("hidden-live"), "hidden-but-live id must survive local removal");
    const visibleIds = ["visible-live", "other"];
    assert.deepEqual(visibleCheckedIds(pruned, visibleIds), ["visible-live"]);
    assert.equal(pruned.size - visibleCheckedIds(pruned, visibleIds).length, 1, "hidden count must not go stale");
  });
});

describe("QueueScreen source guards: separate checked vs detail selection", () => {
  it("keeps bulk-checked set independent from detail selectedId", () => {
    assert.ok(queueSrc.includes("let checkedGenerations = $state<Map<string, number>>"), "missing generation-bound selection");
    assert.ok(queueSrc.includes("let selectedId = $state"), "missing detail selection");
    assert.ok(!queueSrc.includes("checked = selectedId"), "checked must never alias detail selection");
  });

  it("derives visible scope explicitly with a hidden count", () => {
    assert.ok(queueSrc.includes("visibleCheckedIds(checked"), "missing visible scope derivation");
    assert.ok(queueSrc.includes("hiddenCheckedCount"), "missing hidden count");
    assert.ok(
      queueSrc.includes("Select-all applies to visible rows only"),
      "hidden scope must be explained in UI text",
    );
  });

  it("prunes removed records when items change", () => {
    assert.ok(queueSrc.includes("pruneSelectedGenerations(checkedGenerations"), "items sync must prune changed generations");
  });

  it("prunes checked on local sample removal (Cancel/Clear), not only on items change", () => {
    const start = queueSrc.indexOf("function removeRow(");
    assert.ok(start !== -1, "missing sample removeRow");
    const end = queueSrc.indexOf("}", queueSrc.indexOf("selectedId = rows.length", start));
    const body = queueSrc.slice(start, end + 1);
    assert.ok(body.includes("pruneSelectedGenerations(checkedGenerations"), "removeRow must prune checked generations for removed rows");
  });

  it("resets selection on connection change via connectionKey with mode fallback", () => {
    assert.ok(queueSrc.includes("connectionKey"), "missing connectionKey prop");
    assert.ok(
      queueSrc.includes("connectionKey ?? mode"),
      "reset must track connectionKey and fall back to mode",
    );
    assert.ok(
      appSrc.includes("snapshot.connectionSeq"),
      "App must pass the UI-only connection generation (snapshot.connectionSeq), not phase",
    );
    assert.ok(
      !appSrc.includes("connectionKey={snapshot.phase}"),
      "phase alone is not a connection generation: same phase can repeat with overlapping ids",
    );
  });

  it("exposes a UI-only selection generation in snapshots (not a backend epoch)", () => {
    assert.ok(controllerSrc.includes("connectionSeq"), "snapshot must carry the UI-only connection generation");
    assert.ok(
      controllerSrc.includes("this.state.connectionSeq = this.epoch"),
      "generation must mirror the controller epoch on emit",
    );
    assert.ok(
      controllerSrc.includes("connectionSeq: this.state.connectionSeq"),
      "emit must publish the mirrored generation from state",
    );
    assert.ok(
      controllerSrc.includes("Not the Rust backend epoch") ||
        controllerSrc.includes("not the Rust backend epoch"),
      "generation must be documented as UI-only, not the backend epoch",
    );
  });
});

describe("connection generation behavior: same phase with overlapping ids still advances", () => {
  // Behavior-level (no DOM mount): the controller is the source of truth for
  // the UI-only selection generation. Fake invoke bridge; no daemon, no
  // network, no sensitive endpoints. Owner adds browser click/keyboard flows
  // in CI; these guards only pin the generation contract the UI clears on.
  it("bumps connectionSeq across reconnects even when phase and ids repeat", async () => {
    const row = {
      id: "q-1",
      name: "one.iso",
      status: "queued",
      bytesDone: 0,
      bytesTotal: 10,
      speedBps: 0,
      addedAt: 1,
    };
    const seen = [];
    const invoke = async (command) => {
      if (command === "connect_surge") return [{ ...row }];
      if (command === "disconnect_surge") return null;
      return null;
    };
    const controller = new NativeQueueController(invoke, (snapshot) => seen.push(snapshot), 60_000);
    try {
      await controller.connect("http://127.0.0.1:9", "test-token");
      const first = seen[seen.length - 1];
      assert.equal(first.phase, "connected");
      assert.equal(first.connectionSeq, controller.connectionEpoch());
      await controller.disconnect();
      await controller.connect("http://127.0.0.1:9", "test-token");
      const last = seen[seen.length - 1];
      assert.equal(last.phase, "connected", "phase repeats after reconnect");
      assert.deepEqual(
        last.items.map((item) => item.id),
        ["q-1"],
        "overlapping ids across the same-phase reconnect",
      );
      assert.ok(
        last.connectionSeq !== first.connectionSeq,
        "same phase with overlapping ids must still carry a new UI generation",
      );
      assert.equal(last.connectionSeq, controller.connectionEpoch());
    } finally {
      controller.dispose();
    }
  });

  it("projects the real epoch into public state and snapshots across manual disconnect/reconnect", async () => {
    const row = {
      id: "q-1",
      name: "one.iso",
      status: "queued",
      bytesDone: 0,
      bytesTotal: 10,
      speedBps: 0,
      addedAt: 1,
    };
    const seen = [];
    const invoke = async (command) => {
      if (command === "connect_surge") return [{ ...row }];
      if (command === "disconnect_surge") return null;
      return null;
    };
    const controller = new NativeQueueController(invoke, (snapshot) => seen.push(snapshot), 60_000);
    try {
      assert.equal(controller.state.connectionSeq, controller.connectionEpoch(), "initial public state matches epoch");
      await controller.connect("http://127.0.0.1:9", "test-token");
      const first = seen[seen.length - 1];
      assert.equal(first.phase, "connected");
      assert.equal(first.connectionSeq, controller.connectionEpoch(), "connect snapshot matches epoch, not phase");
      assert.equal(
        controller.state.connectionSeq,
        controller.connectionEpoch(),
        "connect public state matches epoch",
      );
      const firstEpoch = controller.connectionEpoch();
      const firstSeq = first.connectionSeq;

      await controller.disconnect();
      const offline = seen[seen.length - 1];
      assert.equal(offline.phase, "offline");
      assert.equal(offline.connectionSeq, controller.connectionEpoch(), "disconnect snapshot matches epoch");
      assert.equal(
        controller.state.connectionSeq,
        controller.connectionEpoch(),
        "disconnect public state matches epoch",
      );
      assert.ok(controller.connectionEpoch() !== firstEpoch, "manual disconnect advances the epoch");

      await controller.connect("http://127.0.0.1:9", "test-token");
      const last = seen[seen.length - 1];
      assert.equal(last.phase, "connected", "phase repeats after manual reconnect; phase is not the epoch");
      assert.deepEqual(
        last.items.map((item) => item.id),
        ["q-1"],
        "repeated ids across the same-phase reconnect",
      );
      assert.equal(last.connectionSeq, controller.connectionEpoch(), "reconnect snapshot matches epoch");
      assert.equal(
        controller.state.connectionSeq,
        controller.connectionEpoch(),
        "reconnect public state matches epoch",
      );
      assert.ok(last.connectionSeq !== firstSeq, "same phase with repeated ids still carries a new generation");
      assert.ok(
        last.connectionSeq !== offline.connectionSeq,
        "reconnect generation differs from the offline generation",
      );
    } finally {
      controller.dispose();
    }
  });
});

describe("QueueScreen source guards: selected pause", () => {
  it("renders select-all, count, and three bulk buttons", () => {
    assert.ok(queueSrc.includes('id="queue-select-all"'), "missing select-all checkbox");
    assert.ok(queueSrc.includes('for="queue-select-all"'), "select-all needs an explicit label association");
    assert.ok(queueSrc.includes("{checkedCount} selected"), "missing honest selected count");
    assert.ok(queueSrc.includes("Pause ${checkedCount} visible selected downloads"));
    assert.ok(queueSrc.includes("Stop ${checkedCount} selected downloads (unavailable"), "Stop button missing");
    assert.ok(queueSrc.includes("aria-label={`Remove ${checkedCount} selected downloads`}"), "Remove button missing");
  });

  it("gates Pause and selected Remove while Stop remains disabled", () => {
    const selectBar = selectBarSection(queueSrc);
    assert.ok(!selectBar.includes("bulk-bar"), "extraction must not leak into the daemon-wide bulk bar");
    const disabledButtons = selectBar.match(/disabled=\{true\}/g) ?? [];
    assert.ok(disabledButtons.length >= 1, "Stop remains disabled");
    // Each labeled control must be independently disabled: co-locate
    // disabled={true} with its own unavailable aria-label inside one
    // <button> opening tag, scoped to the select-bar extraction only.
    assert.ok(selectBar.includes("!selectedPauseAvailable"));
    assert.ok(selectBar.includes("checkedCount === 0 || checkedCount > 100"));
    assert.ok(selectBar.includes("controlsBusy"));
    assert.ok(selectBar.includes("onPauseSelected?.(checkedVisibleTargets.map(target => ({ ...target })))"));
    assert.ok(selectBar.includes("selectionHasUnknownGeneration"));
    assert.ok(selectBar.includes("rows visible and selected when Pause was pressed"));
    assert.ok(selectBar.includes("Visible selections only. Remove keeps files."), "short visible selected-actions line must stay");
    assert.ok(/<details class="select-details">\s*<summary>Action details<\/summary>/.test(selectBar), "selected caveats must be in a closed Action details disclosure");
    assert.ok(selectBar.includes("Acknowledged means Pause was requested, not necessarily paused"), "Pause caveat must state acknowledgement is a request, not necessarily paused");
    assert.ok(selectBar.includes("uses the ID, not an immutable identity"), "Pause caveat must state ID is not immutable identity");
    assert.ok(selectBar.includes("hidden selections are excluded"), "selected caveats must exclude hidden selections");
    assert.ok(selectBar.includes('aria-describedby="selected-actions-help selected-pause-help"'), "Pause must reference visible and detail help");
    assert.ok(selectBar.includes('aria-describedby="selected-actions-help selected-remove-help"'), "Remove must reference visible and detail help");
    assert.ok(selectBar.includes('id="selected-actions-help"') && selectBar.includes('id="selected-pause-help"') && selectBar.includes('id="selected-remove-help"'), "referenced selected help ids must exist");
    assert.ok(queueSrc.includes('id="bulk-actions-help">Entire queue, not just filtered rows.'), "bulk hint must be the brief entire-queue line");
    assert.ok(queueSrc.includes("<summary>Queue action details</summary>") && queueSrc.includes('class="bulk-details bulk-action-details"') && queueSrc.includes('id="bulk-actions-details-help"'), "bulk extra semantics must be in a closed Queue action details disclosure with a stable describedby id");
    assert.ok(queueSrc.includes(".select-details summary::before") && queueSrc.includes(".bulk-action-details summary::before"), "new disclosures need explicit triangles because flex suppresses the native marker");
    assert.ok(queueSrc.includes(".select-details[open] summary::before") && queueSrc.includes(".bulk-action-details[open] summary::before"), "disclosure triangles must change when open");
    assert.ok(!queueSrc.includes(".bulk-details summary::before") && queueSrc.includes('<details class="bulk-details">'), "existing bulk failure details must not gain the new triangle or scoped class");
    assert.ok(selectBar.includes("Request {index + 1} — {result.name} —"));
    assert.ok(selectBar.includes("requestOrdinals.get(result.id) !== index + 1"));
    assert.ok(selectBar.includes("Captured row is not currently visible"));
    assert.ok(selectBar.includes('role="status" aria-live="polite"'));
    assert.ok(!selectBar.includes("{@html"), "result names must use Svelte text escaping");
    assert.ok(!selectBar.includes("{result.id}"), "result IDs must not be rendered");
    const stopButton = selectBar.match(
      /<button[^>]*disabled=\{true\}[^>]*Stop \$\{checkedCount\} selected downloads \(unavailable/,
    );
    assert.ok(stopButton, "Stop selected button must be individually disabled={true} with unavailable label");
    const removeButton = selectBar.match(
      /<button[^>]*disabled=\{selectedRemoveDisabled\}[^>]*aria-label=\{`Remove \$\{checkedCount\} selected downloads`\}/,
    );
    assert.ok(removeButton, "Remove selected button must use enabled eligibility gating, not permanent disabled");
    assert.ok(selectBar.includes("onclick={openSelectedRemoval}"), "Remove must open the explicit confirmation");
    assert.ok(selectBar.includes("Selected Stop is unavailable"), "missing unavailable wording");
    assert.ok(selectBar.includes('aria-describedby="select-actions-unavailable"'), "Stop button must reference the reason");
    assert.ok(selectBar.includes('id="select-actions-unavailable"'), "reason note must have a stable id");
  });

  it("places the same ordinal on the keyboard-focusable row and in its accessible name", () => {
    assert.ok(queueSrc.includes("{@const requestOrdinal = requestOrdinals.get(item.id)}"));
    assert.ok(queueSrc.includes('class="request-ordinal" aria-hidden="true">Request {requestOrdinal}'));
    assert.ok(queueSrc.includes("queueRowInspectLabel(item.name, item.status, lifecycleSuffix(item), pct, requestOrdinal)"));
    assert.ok(queueSrc.includes('class="row-main"'));
    assert.ok(queueSrc.includes(":focus-visible"), "keyboard focus remains visible");
    assert.ok(queueSrc.includes("visibleRequestOrdinals(selectedPause?.results ?? [], rows, filtered, selectedPause?.previousConnection ?? false)"));
  });

  it("uses the visible filename rather than a redacted result name in the inspect label", () => {
    const result = { id: "opaque-id", addedAt: 1, name: "Download" };
    const row = { id: "opaque-id", addedAt: 1, name: "manual.iso", selectedPauseGenerationReliable: true };
    const results = [{ id: "other", addedAt: 1, name: "Download" }, result];
    const ordinal = visibleRequestOrdinals(results, [row], [row], false).get(row.id);
    const label = queueRowInspectLabel(row.name, "active", "", 50, ordinal);
    assert.equal(label, "Inspect manual.iso, status active, 50 percent, Request 2");
    assert.ok(!label.includes(result.name));
    assert.ok(!label.includes(row.id));
  });

  it("never wires bulk selection to daemon-wide bulk, samples, callbacks, or dialogs", () => {
    assert.ok(!queueSrc.includes("onPreviewBulk"), "no preview bulk callback in production");
    assert.ok(!queueSrc.includes("previewCheckedIds"), "no preview fixtures in production");
    assert.ok(!queueSrc.includes("previewDeleteOpen"), "no preview dialog state in production");
    assert.ok(!queueSrc.includes("DeleteProofDialog"), "no proof dialog in production");
    const selectBar = selectBarSection(queueSrc);
    assert.ok(!selectBar.includes("bulk-bar"), "extraction must not leak into the daemon-wide bulk bar");
    assert.ok(!selectBar.includes("onBulkControl"), "selection bar must not call daemon-wide bulk");
    assert.ok(!selectBar.includes("setStatus("), "selection bar must not run local sample actions");
  });

  it("select-all is indeterminate and keyboard accessible", () => {
    assert.ok(queueSrc.includes("bind:this={selectAllEl}"), "select-all needs a ref for indeterminate");
    assert.ok(queueSrc.includes("el.indeterminate = someVisibleChecked && !allVisibleChecked"), "indeterminate state missing");
    assert.ok(queueSrc.includes("aria-label={allVisibleChecked ?"), "select-all needs a state-aware label");
    assert.ok(queueSrc.includes("aria-label={`Select ${item.name} for bulk action`}"), "row checkboxes need names");
    assert.ok(queueSrc.includes("id={`queue-check-${item.id}`}"), "row checkboxes need stable ids");
    assert.ok(queueSrc.includes(":focus-visible"), "focus ring must exist");
  });
});

describe("QueueScreen source guards: approved geometry, responsive, preserved behavior", () => {
  it("uses compact rows with left checkboxes and right-aligned actions", () => {
    assert.ok(queueSrc.includes(".row-check"), "missing left checkbox style");
    assert.ok(queueSrc.includes("flex-direction: row"), "rows must be horizontal (checkbox | main | actions)");
    assert.ok(queueSrc.includes("flex: 0 0 auto"), "per-row actions must hold the right edge");
    assert.ok(queueSrc.includes('data-checked={checked.has(item.id)}'), "checked rows must expose data-checked");
    assert.ok(queueSrc.includes(".row[data-checked"), "checked rows need dashed styling");
    assert.ok(queueSrc.includes("border-style: dashed"), "checked rows must read dashed");
    assert.ok(queueSrc.includes(".row[data-selected"), "detail-selected row keeps the accent rule");
  });

  it("stays responsive at 320px+ with wrapping bars and single-line affordances", () => {
    assert.ok(queueSrc.includes(".select-bar"), "missing selection bar");
    assert.ok(queueSrc.includes("flex-wrap: wrap"), "bars must wrap on narrow screens");
    assert.ok(queueSrc.includes("min-width: 0"), "flex children must shrink without overflow");
    assert.ok(queueSrc.includes("white-space: nowrap"), "affordances must stay single-line");
  });

  it("keeps row focus outlines visible without breaking label ellipsis", () => {
    // Source-string guards only (no DOM mount): browser focus capture stays
    // with the owner in CI. The outer row must not clip :focus-visible rings;
    // truncation stays on the inner label chain.
    const rowRule = queueSrc.match(/\.row\s*\{[^}]*\}/);
    assert.ok(rowRule, "missing outer .row rule");
    assert.ok(!rowRule[0].includes("overflow: hidden"), "outer .row must not clip focus outlines");
    assert.ok(rowRule[0].includes("overflow: visible"), "outer .row must stay visible for focus rings");
    const nameRule = queueSrc.match(/\.row-name\s*\{[^}]*\}/);
    assert.ok(nameRule, "missing .row-name rule");
    assert.ok(nameRule[0].includes("overflow: hidden"), "label must still truncate");
    assert.ok(nameRule[0].includes("text-overflow: ellipsis"), "label must still ellipsize");
    assert.ok(nameRule[0].includes("white-space: nowrap"), "label must stay single-line");
    assert.ok(queueSrc.includes(":focus-visible"), "focus ring must exist");
  });

  it("preserves native individual actions and sample local actions", () => {
    assert.ok(queueSrc.includes('onControl(nativePrimary, sel.id)'), "native pause/resume must stay");
    assert.ok(queueSrc.includes('onRetireRecord({ ...target })'), "native conditional record retirement must stay");
    assert.ok(!queueSrc.includes('onControl("removeRecord"'), "the ID-only remove control path must not remain");
    assert.ok(!queueSrc.includes("pendingRemoveId"), "removal confirmation must capture full identity, not just an id");
    assert.ok(queueSrc.includes("Open download location"), "native open-location must stay");
    assert.ok(queueSrc.includes("actionsFor(sel)"), "sample detail actions must stay");
    assert.ok(queueSrc.includes("actionsFor(item)"), "sample per-row actions must stay");
    assert.ok(queueSrc.includes("Pause all") && queueSrc.includes("Resume all"), "daemon-wide bulk bar must stay");
  });

  it("captures ID plus immutable incarnation at selection and confirmation", () => {
    assert.ok(queueSrc.includes("let selectedIncarnation = $state"), "selection must capture the snapshot incarnation");
    assert.ok(queueSrc.includes("selectedIncarnation = rowIncarnation(item)"), "row selection must bind its current snapshot token");
    assert.ok(queueSrc.includes("pendingRemove = { id: sel.id, incarnation: selectedToken, connectionKey: connectionKey ?? null }"), "confirmation must capture id, token, and connection generation");
    assert.ok(queueSrc.includes("pendingRemove.incarnation === selectedToken"), "confirmation must fail closed if the identity changed");
    assert.ok(queueSrc.includes("target.incarnation !== selectedToken"), "confirm click must not silently retarget");
    assert.ok(queueSrc.includes("Never rewrite selectedIncarnation"), "same-ID replacement must remain stale");
    assert.ok(queueSrc.includes("rowIncarnation(sel)"), "malformed/absent snapshot token must disable removal");
    assert.ok(queueSrc.includes("rowIncarnation(matching[0]) !== pending.incarnation"), "confirmation must fail closed on row replacement");
    assert.ok(appSrc.includes("onRetireRecord={handleNativeRetire}"), "App must wire the distinct retire callback");
    assert.ok(controllerSrc.includes('invoke("retire_from_queue_snapshot"'), "controller must call the distinct conditional retire bridge");
    assert.ok(!controllerSrc.includes('action: "removeRecord"'), "controller must not dispatch the legacy remove action");
  });
});
