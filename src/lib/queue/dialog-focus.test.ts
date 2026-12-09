// @ts-nocheck — exercised at runtime by node --test (type stripping).
import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { trapFocusIndex } from "../dialog-focus.ts";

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
