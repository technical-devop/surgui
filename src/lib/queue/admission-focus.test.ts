import { describe, it } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  focusAfterAdmissionDismiss,
  type AdmissionFocusControl,
} from "./admission-focus.ts";

function domHarness(handles: string[]) {
  const doc = { activeElement: null as object | null };
  const rows = new Map<
    string,
    { handle: string; check: AdmissionFocusControl; dismiss: AdmissionFocusControl }
  >();
  const controls: AdmissionFocusControl[] = [];
  for (const handle of handles) {
    const check: AdmissionFocusControl = {
      handle,
      disabled: false,
      focus() {
        doc.activeElement = this;
      },
    };
    const dismiss: AdmissionFocusControl = {
      handle,
      disabled: false,
      focus() {
        doc.activeElement = this;
      },
    };
    rows.set(handle, { handle, check, dismiss });
    controls.push(check, dismiss);
  }
  const addInput = {
    disabled: false,
    focusCalls: 0,
    focus() {
      this.focusCalls += 1;
      doc.activeElement = this;
    },
  };
  const addPanelFallback = {
    disabled: false,
    focusCalls: 0,
    focus() {
      this.focusCalls += 1;
      doc.activeElement = this;
    },
  };
  function removeRow(handle: string) {
    rows.delete(handle);
    for (let index = controls.length - 1; index >= 0; index--) {
      if (controls[index].handle === handle) controls.splice(index, 1);
    }
  }
  return { doc, rows, controls, addInput, addPanelFallback, removeRow };
}

describe("admission dismiss focus", () => {
  it("moves focus to the next surviving notice control when a focused row is removed", () => {
    const dom = domHarness(["admission-1", "admission-2", "admission-3"]);
    const focused = dom.rows.get("admission-1")!.dismiss;
    focused.focus();
    assert.equal(dom.doc.activeElement, focused);

    dom.removeRow("admission-1");
    const target = focusAfterAdmissionDismiss("admission-1", {
      handles: ["admission-1", "admission-2", "admission-3"],
      controls: dom.controls,
      addInput: dom.addInput,
    });
    assert.equal(target, dom.rows.get("admission-2")!.check);
    assert.equal(dom.doc.activeElement, dom.rows.get("admission-2")!.check);
  });

  it("skips disabled controls and focuses a surviving unhidden action", () => {
    const dom = domHarness(["admission-1", "admission-2"]);
    dom.rows.get("admission-2")!.check.disabled = true;

    dom.removeRow("admission-1");
    const target = focusAfterAdmissionDismiss("admission-1", {
      handles: ["admission-1", "admission-2"],
      controls: dom.controls,
      addInput: dom.addInput,
    });
    assert.equal(target, dom.rows.get("admission-2")!.dismiss);
    assert.equal(dom.doc.activeElement, dom.rows.get("admission-2")!.dismiss);
  });

  it("falls back to the previous surviving notice when the last row is dismissed", () => {
    const dom = domHarness(["admission-1", "admission-2"]);
    dom.removeRow("admission-2");

    const target = focusAfterAdmissionDismiss("admission-2", {
      handles: ["admission-1", "admission-2"],
      controls: dom.controls,
      addInput: dom.addInput,
    });
    assert.equal(target, dom.rows.get("admission-1")!.check);
    assert.equal(dom.doc.activeElement, dom.rows.get("admission-1")!.check);
  });

  it("moves focus to the Add input when no notice controls survive", () => {
    const dom = domHarness(["admission-1"]);
    dom.rows.get("admission-1")!.dismiss.focus();
    dom.removeRow("admission-1");

    const target = focusAfterAdmissionDismiss("admission-1", {
      handles: ["admission-1"],
      controls: dom.controls,
      addInput: dom.addInput,
    });
    assert.equal(target, dom.addInput);
    assert.equal(dom.doc.activeElement, dom.addInput);
  });

  it("falls back to the Add panel when the Add input is disabled and no notice controls survive", () => {
    const dom = domHarness(["admission-1"]);
    dom.rows.get("admission-1")!.dismiss.focus();
    dom.removeRow("admission-1");
    dom.addInput.disabled = true;

    const target = focusAfterAdmissionDismiss("admission-1", {
      handles: ["admission-1"],
      controls: dom.controls,
      addInput: dom.addInput,
      addPanelFallback: dom.addPanelFallback,
    });
    assert.equal(target, dom.addPanelFallback);
    assert.equal(dom.doc.activeElement, dom.addPanelFallback);
    assert.equal(dom.addInput.focusCalls, 0);
    assert.equal(dom.addPanelFallback.focusCalls, 1);
  });

  it("does not focus a disabled Add input when no fallback is supplied", () => {
    const dom = domHarness(["admission-1"]);
    dom.rows.get("admission-1")!.dismiss.focus();
    dom.removeRow("admission-1");
    // Browsers drop focus to <body> when the focused row is removed; a
    // disabled textarea's focus() would silently leave it there.
    dom.doc.activeElement = null;
    dom.addInput.disabled = true;

    const target = focusAfterAdmissionDismiss("admission-1", {
      handles: ["admission-1"],
      controls: dom.controls,
      addInput: dom.addInput,
    });
    assert.equal(target, null);
    assert.equal(dom.addInput.focusCalls, 0);
    assert.equal(dom.doc.activeElement, null);
  });

  it("prefers an enabled Add input over the Add panel fallback", () => {
    const dom = domHarness(["admission-1"]);
    dom.removeRow("admission-1");

    const target = focusAfterAdmissionDismiss("admission-1", {
      handles: ["admission-1"],
      controls: dom.controls,
      addInput: dom.addInput,
      addPanelFallback: dom.addPanelFallback,
    });
    assert.equal(target, dom.addInput);
    assert.equal(dom.doc.activeElement, dom.addInput);
    assert.equal(dom.addPanelFallback.focusCalls, 0);
  });

  it("uses the Add panel fallback when the Add input is unavailable", () => {
    const dom = domHarness(["admission-1"]);
    dom.removeRow("admission-1");

    const target = focusAfterAdmissionDismiss("admission-1", {
      handles: ["admission-1"],
      controls: dom.controls,
      addInput: null,
      addPanelFallback: dom.addPanelFallback,
    });
    assert.equal(target, dom.addPanelFallback);
    assert.equal(dom.doc.activeElement, dom.addPanelFallback);
  });

  it("keeps notice-control priority over the fallback when the Add input is disabled", () => {
    const dom = domHarness(["admission-1", "admission-2"]);
    dom.removeRow("admission-1");
    dom.addInput.disabled = true;

    const target = focusAfterAdmissionDismiss("admission-1", {
      handles: ["admission-1", "admission-2"],
      controls: dom.controls,
      addInput: dom.addInput,
      addPanelFallback: dom.addPanelFallback,
    });
    assert.equal(target, dom.rows.get("admission-2")!.check);
    assert.equal(dom.doc.activeElement, dom.rows.get("admission-2")!.check);
    assert.equal(dom.addInput.focusCalls, 0);
    assert.equal(dom.addPanelFallback.focusCalls, 0);
  });

  it("returns the same stable Add panel fallback across repeated dismissals", () => {
    const dom = domHarness([]);
    dom.addInput.disabled = true;

    const first = focusAfterAdmissionDismiss("admission-1", {
      handles: ["admission-1"],
      controls: dom.controls,
      addInput: dom.addInput,
      addPanelFallback: dom.addPanelFallback,
    });
    const second = focusAfterAdmissionDismiss("admission-2", {
      handles: ["admission-2"],
      controls: dom.controls,
      addInput: dom.addInput,
      addPanelFallback: dom.addPanelFallback,
    });
    assert.equal(first, dom.addPanelFallback);
    assert.equal(second, dom.addPanelFallback);
    assert.equal(first, second);
    assert.equal(dom.addPanelFallback.focusCalls, 2);
    assert.equal(dom.doc.activeElement, dom.addPanelFallback);
  });

  it("wires the Add panel fallback as a persistent programmatically focusable section", () => {
    const here = path.dirname(fileURLToPath(import.meta.url));
    const src = fs.readFileSync(path.join(here, "..", "App.svelte"), "utf8");
    assert.ok(src.includes("let addPanelFallback = $state<HTMLElement | null>(null);"));
    assert.ok(
      src.includes(
        '<section class="add-panel" aria-label="Add downloads" tabindex="-1" bind:this={addPanelFallback}>',
      ),
    );
    assert.ok(src.includes("addInput: addUrlInput"));
    assert.ok(src.includes("addPanelFallback,"));
    // The section wraps the notices rather than being rendered per notice,
    // so the same element survives a dismissal that removes the last row.
    const sectionIndex = src.indexOf('aria-label="Add downloads"');
    const noticesIndex = src.indexOf("{#if admissionNotices.length > 0}");
    assert.ok(sectionIndex >= 0 && noticesIndex > sectionIndex);
  });
});
