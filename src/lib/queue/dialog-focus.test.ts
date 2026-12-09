// @ts-nocheck — exercised at runtime by node --test (type stripping).
import { describe, it } from "node:test";
import assert from "node:assert/strict";
import {
  inertDialogBackground,
  restoreDialogBackground,
  trapFocusIndex,
} from "../dialog-focus.ts";

describe("dialog Tab cycle", () => {
  it("moves forward and wraps at the last focusable element", () => {
    assert.equal(trapFocusIndex(3, 0, false), 1);
    assert.equal(trapFocusIndex(3, 1, false), 2);
    assert.equal(trapFocusIndex(3, 2, false), 0);
  });

  it("moves backward and wraps at the first focusable element", () => {
    assert.equal(trapFocusIndex(3, 2, true), 1);
    assert.equal(trapFocusIndex(3, 1, true), 0);
    assert.equal(trapFocusIndex(3, 0, true), 2);
  });

  it("enters the cycle from the dialog itself", () => {
    assert.equal(trapFocusIndex(3, -1, false), 0);
    assert.equal(trapFocusIndex(3, -1, true), 2);
  });

  it("keeps focus on the dialog when every action is disabled", () => {
    assert.equal(trapFocusIndex(0, -1, false), -1);
    assert.equal(trapFocusIndex(0, -1, true), -1);
  });
});

describe("dialog fallback background modality", () => {
  // Minimal DOM-shaped tree: the walker only needs parentElement, children,
  // and the reflected `inert` property.
  function node(children = []) {
    const element = { inert: false, parentElement: null, children };
    for (const child of children) child.parentElement = element;
    return element;
  }

  it("inerts background siblings along the ancestor chain, never the modal subtree", () => {
    const dialog = node();
    const backdrop = node();
    const layer = node([backdrop, dialog]);
    const header = node();
    const page = node();
    const root = node([header, page, layer]);
    const body = node([root]);

    const inerted = inertDialogBackground(layer);

    assert.equal(inerted.length, 2);
    assert.ok(inerted.includes(header));
    assert.ok(inerted.includes(page));
    assert.equal(header.inert, true);
    assert.equal(page.inert, true);
    assert.equal(layer.inert, false);
    assert.equal(dialog.inert, false);
    assert.equal(backdrop.inert, false);
    assert.equal(root.inert, false);
    assert.equal(body.inert, false);
  });

  it("leaves an already-inert node alone and restores only its own changes", () => {
    const dialog = node();
    const layer = node([dialog]);
    const alreadyInert = node();
    alreadyInert.inert = true;
    const sibling = node();
    const root = node([alreadyInert, sibling, layer]);
    node([root]);

    const inerted = inertDialogBackground(layer);

    assert.equal(inerted.length, 1);
    assert.ok(inerted.includes(sibling));
    assert.equal(alreadyInert.inert, true);
    assert.equal(sibling.inert, true);

    restoreDialogBackground(inerted);

    assert.equal(sibling.inert, false);
    assert.equal(alreadyInert.inert, true, "pre-existing inert is not cleared");
  });

  it("does nothing when there is no root", () => {
    assert.deepEqual(inertDialogBackground(null), []);
  });
});
