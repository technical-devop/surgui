import { describe, it } from "node:test";
import assert from "node:assert/strict";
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
    focus() {
      doc.activeElement = this;
    },
  };
  function removeRow(handle: string) {
    rows.delete(handle);
    for (let index = controls.length - 1; index >= 0; index--) {
      if (controls[index].handle === handle) controls.splice(index, 1);
    }
  }
  return { doc, rows, controls, addInput, removeRow };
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
});
