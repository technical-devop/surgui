// @ts-nocheck — exercised at runtime by node --test (type stripping).
import { describe, it } from "node:test";
import assert from "node:assert/strict";
import {
  toggleSelectedRemoval,
  captureSelectedRemovalTargets,
} from "./selected-removal.ts";
import { captureVisibleSelection } from "./selected-pause.ts";

const CONNECTION = 7;
const TOKEN_A = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
const TOKEN_B = "22222222-2222-4222-8222-222222222222";

function row(id, incarnation, addedAt = 100, overrides = {}) {
  return {
    id,
    name: `${id}.iso`,
    status: "active",
    bytesDone: 0,
    bytesTotal: 10,
    speedBps: 0,
    addedAt,
    incarnation,
    ...overrides,
  };
}

function selectRows(rows, connectionKey = CONNECTION) {
  let checked = new Map();
  for (const item of rows) {
    checked = toggleSelectedRemoval(checked, item, true, connectionKey);
  }
  return checked;
}

function target(id, incarnation, connectionKey = CONNECTION) {
  return { id, incarnation, connectionKey };
}

describe("selected record-only removal selection contract", () => {
  it("captures ID plus daemon incarnation at selection time and validates latest visible match", () => {
    const selectedRow = row("row-1", TOKEN_A);
    const checked = toggleSelectedRemoval(new Map(), selectedRow, true, CONNECTION);
    assert.deepEqual(captureSelectedRemovalTargets(checked, [{ ...selectedRow }], CONNECTION), [
      target("row-1", TOKEN_A),
    ]);
    assert.deepEqual(
      captureSelectedRemovalTargets(checked, [{ ...selectedRow, incarnation: TOKEN_B }], CONNECTION),
      [],
      "a same-ID, same-addedAt replacement with another incarnation must not be selected",
    );
  });

  it("fails closed on same-ID same-addedAt replacement and never silently retargets", () => {
    const selectedRow = row("row-1", TOKEN_A, 123);
    const replacement = row("row-1", TOKEN_B, 123);
    const checked = selectRows([selectedRow]);
    const captured = captureSelectedRemovalTargets(checked, [replacement], CONNECTION);
    assert.deepEqual(captured, []);
    assert.ok(captured.every((entry) => entry.incarnation !== TOKEN_B));
  });

  it("keeps an unchanged matching row eligible as the control", () => {
    const selectedRow = row("row-1", TOKEN_A, 123);
    const checked = selectRows([selectedRow]);
    assert.deepEqual(captureSelectedRemovalTargets(checked, [row("row-1", TOKEN_A, 123)], CONNECTION), [
      target("row-1", TOKEN_A),
    ]);
  });

  it("treats missing, malformed, and ID-only incarnations as ineligible", () => {
    assert.notEqual(TOKEN_A.toUpperCase(), TOKEN_A);
    for (const incarnation of [undefined, null, "", "not-a-uuid", TOKEN_A.toUpperCase()]) {
      const suspect = row("row-1", incarnation);
      const checked = selectRows([suspect]);
      assert.deepEqual(
        captureSelectedRemovalTargets(checked, [{ ...suspect }], CONNECTION),
        [],
        `incarnation ${String(incarnation)} must be ineligible`,
      );
    }
    const missingInSelection = new Map([
      ["row-1", { id: "row-1", connectionKey: CONNECTION }],
    ]);
    assert.deepEqual(
      captureSelectedRemovalTargets(missingInSelection, [row("row-1", TOKEN_A)], CONNECTION),
      [],
      "an ID-only captured selection must not gain a token from the latest row",
    );
    const malformedInSelection = new Map([
      ["row-1", target("row-1", "not-a-uuid")],
    ]);
    assert.deepEqual(
      captureSelectedRemovalTargets(malformedInSelection, [row("row-1", "not-a-uuid")], CONNECTION),
      [],
    );
  });

  it("limits targets to the latest visible snapshot and rejects hidden selections", () => {
    const a = row("a", TOKEN_A);
    const b = row("b", TOKEN_B);
    const hidden = row("hidden", TOKEN_A);
    const checked = selectRows([a, b, hidden]);
    assert.deepEqual(captureSelectedRemovalTargets(checked, [a, b], CONNECTION), [
      target("a", TOKEN_A),
      target("b", TOKEN_B),
    ]);
    assert.deepEqual(captureSelectedRemovalTargets(checked, [b], CONNECTION), [
      target("b", TOKEN_B),
    ]);
  });

  it("binds targets to the selection-time connection generation", () => {
    const selectedRow = row("row-1", TOKEN_A);
    const checked = selectRows([selectedRow], CONNECTION);
    assert.deepEqual(captureSelectedRemovalTargets(checked, [selectedRow], CONNECTION + 1), []);
    assert.deepEqual(captureSelectedRemovalTargets(checked, [selectedRow], CONNECTION), [
      target("row-1", TOKEN_A, CONNECTION),
    ]);
  });

  it("does not change selected Pause's addedAt snapshot behavior", () => {
    const selectedRow = row("row-1", TOKEN_A, 123);
    const checked = new Map([[selectedRow.id, selectedRow.addedAt]]);
    assert.deepEqual(captureVisibleSelection(checked, [row("row-1", TOKEN_A, 123)]), [
      { id: "row-1", addedAt: 123 },
    ]);
    assert.deepEqual(captureVisibleSelection(checked, [row("row-1", TOKEN_B, 124)]), []);
  });
});
