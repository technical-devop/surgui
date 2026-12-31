// @ts-nocheck — exercised at runtime by node --test (type stripping).
import { describe, it } from "node:test";
import assert from "node:assert/strict";
import {
  inertDialogBackground,
  inertDialogBackgroundResult,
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
    assert.deepEqual(inertDialogBackgroundResult(null), {
      inerted: [],
      complete: true,
    });
  });

  it("reports incomplete isolation when the inert property is missing", () => {
    // Old WebViews can expose HTML elements without any `inert` property. The
    // fallback must not open over a still-focusable page.
    function legacyNode(children = []) {
      const element = { parentElement: null, children };
      for (const child of children) child.parentElement = element;
      return element;
    }
    const dialog = legacyNode();
    const legacySibling = legacyNode();
    const layer = legacyNode([dialog]);
    const root = legacyNode([legacySibling, layer]);
    legacyNode([root]);

    const result = inertDialogBackgroundResult(layer);

    assert.equal(result.complete, false);
    assert.equal(result.inerted.length, 0);
  });

  it("fails closed for an HTML element without inert when a DOM constructor exists", () => {
    // Model the old-WebView case with an HTML constructor present: the element
    // is a real HTML node candidate but exposes no `inert`, so isolation is not
    // guaranteed. Non-HTML siblings (for example SVG) are still skipped.
    const previous = Object.getOwnPropertyDescriptor(globalThis, "HTMLElement");
    class FakeHTMLElement {
      constructor() {
        this.parentElement = null;
        this.children = [];
      }
    }
    Object.defineProperty(globalThis, "HTMLElement", {
      configurable: true,
      writable: true,
      value: FakeHTMLElement,
    });
    try {
      const dialog = new FakeHTMLElement();
      const legacySibling = new FakeHTMLElement();
      const svgLike = { parentElement: null, children: [] };
      const layer = new FakeHTMLElement();
      const root = new FakeHTMLElement();
      const top = new FakeHTMLElement();
      layer.children = [dialog];
      dialog.parentElement = layer;
      root.children = [legacySibling, svgLike, layer];
      legacySibling.parentElement = root;
      svgLike.parentElement = root;
      layer.parentElement = root;
      top.children = [root];
      root.parentElement = top;

      const result = inertDialogBackgroundResult(layer);

      assert.equal(result.complete, false);
      assert.equal(result.inerted.length, 0);
    } finally {
      if (previous) {
        Object.defineProperty(globalThis, "HTMLElement", previous);
      } else {
        delete globalThis.HTMLElement;
      }
    }
  });

  it("reports incomplete isolation when inert does not reflect its value", () => {
    // A shim may expose the property but ignore writes; that cannot prove the
    // background is isolated.
    const shim = {
      parentElement: null,
      children: [],
      get inert() {
        return false;
      },
      set inert(_value) {
        // Deliberately not reflected.
      },
    };
    const dialog = node();
    const layer = node([dialog]);
    const root = node([shim, layer]);
    node([root]);

    const result = inertDialogBackgroundResult(layer);

    assert.equal(result.complete, false);
    assert.equal(result.inerted.length, 0);
    assert.equal(shim.inert, false);
  });

  it("reports complete isolation when every background sibling reflects inert", () => {
    const dialog = node();
    const layer = node([dialog]);
    const sibling = node();
    const root = node([sibling, layer]);
    node([root]);

    const result = inertDialogBackgroundResult(layer);

    assert.equal(result.complete, true);
    assert.deepEqual(result.inerted, [sibling]);
    assert.equal(sibling.inert, true);
  });
});
