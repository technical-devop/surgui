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

  it("fails closed for duplicate visible IDs and never picks one copy", () => {
    const a = row("a", TOKEN_A);
    const b = row("b", TOKEN_B);
    const checked = selectRows([a, b]);
    assert.deepEqual(
      captureSelectedRemovalTargets(checked, [a, { ...a }, b], CONNECTION),
      [target("b", TOKEN_B)],
      "an exactly duplicated visible id is ambiguous even when both copies match",
    );
    assert.deepEqual(
      captureSelectedRemovalTargets(checked, [a, row("a", TOKEN_B), b], CONNECTION),
      [target("b", TOKEN_B)],
      "a conflicting duplicate must never retarget the selection to the other copy",
    );
    const reselected = toggleSelectedRemoval(checked, a, true, CONNECTION);
    assert.equal(reselected.size, 2, "re-selecting a row must not duplicate its target");
    assert.deepEqual(captureSelectedRemovalTargets(reselected, [a, b], CONNECTION), [
      target("a", TOKEN_A),
      target("b", TOKEN_B),
    ]);
  });

  it("keeps a row eligible when addedAt changes but the daemon incarnation is unchanged", () => {
    const selectedRow = row("row-1", TOKEN_A, 100);
    const checked = selectRows([selectedRow]);
    assert.deepEqual(
      captureSelectedRemovalTargets(checked, [row("row-1", TOKEN_A, 999)], CONNECTION),
      [target("row-1", TOKEN_A)],
      "removal identity is the incarnation, not the Pause addedAt generation",
    );
    assert.deepEqual(
      captureSelectedRemovalTargets(checked, [{ ...selectedRow, addedAt: undefined }], CONNECTION),
      [target("row-1", TOKEN_A)],
      "a changed or missing addedAt must not affect an unchanged incarnation",
    );
  });

  it("fails closed on malformed selection data without deriving identity from later rows", () => {
    const good = row("row-1", TOKEN_A);
    for (const badChecked of [null, undefined, {}, [], "row-1", 7]) {
      assert.deepEqual(
        captureSelectedRemovalTargets(badChecked, [good], CONNECTION),
        [],
        "a non-Map selection must capture nothing",
      );
    }
    const malformedEntries = [
      null,
      undefined,
      "row-1",
      7,
      [],
      {},
      { incarnation: TOKEN_A, connectionKey: CONNECTION },
      { id: "other", incarnation: TOKEN_A, connectionKey: CONNECTION },
      { id: "row-1", incarnation: TOKEN_A },
      { id: "row-1", incarnation: TOKEN_A, connectionKey: String(CONNECTION) },
      { id: "row-1", incarnation: TOKEN_A.toUpperCase(), connectionKey: CONNECTION },
    ];
    for (const entry of malformedEntries) {
      assert.deepEqual(
        captureSelectedRemovalTargets(new Map([["row-1", entry]]), [good], CONNECTION),
        [],
        `malformed selection entry ${JSON.stringify(entry)} must be ineligible`,
      );
    }
    const mixed = new Map([
      ["bad", null],
      ["row-1", target("row-1", TOKEN_A)],
    ]);
    assert.deepEqual(captureSelectedRemovalTargets(mixed, [good], CONNECTION), [
      target("row-1", TOKEN_A),
    ]);

    for (const badRow of [
      null,
      undefined,
      {},
      { id: "", incarnation: TOKEN_A },
      { id: 7, incarnation: TOKEN_A },
      row("row-1", undefined),
      row("row-1", "not-a-uuid"),
      row("row-1", TOKEN_A.toUpperCase()),
    ]) {
      const before = new Map();
      const after = toggleSelectedRemoval(before, badRow, true, CONNECTION);
      assert.equal(after.size, 0, "a malformed row must not be captured at toggle time");
      assert.equal(before.size, 0, "toggle must not mutate its input Map");
      assert.notStrictEqual(after, before);
    }
    const invalidChecked = toggleSelectedRemoval(new Map(), row("row-1", undefined), true, CONNECTION);
    assert.deepEqual(
      captureSelectedRemovalTargets(invalidChecked, [good], CONNECTION),
      [],
      "an invalid toggle-on must not gain a token from a later valid row",
    );

    const checked = selectRows([good]);
    for (const badVisible of [null, undefined, {}, "row-1"]) {
      assert.deepEqual(captureSelectedRemovalTargets(checked, badVisible, CONNECTION), []);
    }
    assert.deepEqual(captureSelectedRemovalTargets(checked, [null, undefined, "x", {}], CONNECTION), []);
    assert.deepEqual(captureSelectedRemovalTargets(checked, [null, { ...good }], CONNECTION), [
      target("row-1", TOKEN_A),
    ]);
  });

  it("fails closed for unknown, unsafe, or disconnected connection generations", () => {
    const selectedRow = row("row-1", TOKEN_A);
    const invalidKeys = [
      undefined,
      null,
      "",
      "7",
      0,
      -1,
      1.5,
      NaN,
      Infinity,
      -Infinity,
      Number.MAX_SAFE_INTEGER,
      Number.MAX_SAFE_INTEGER + 1,
      {},
      [],
    ];
    for (const key of invalidKeys) {
      const label = `connectionKey ${String(key)}`;
      const toggled = toggleSelectedRemoval(new Map(), selectedRow, true, key);
      assert.equal(toggled.size, 0, `${label} must not be captured at toggle time`);
      const validChecked = selectRows([selectedRow]);
      assert.deepEqual(
        captureSelectedRemovalTargets(validChecked, [selectedRow], key),
        [],
        `${label} must not capture at confirmation time`,
      );
      const stored = new Map([["row-1", { id: "row-1", incarnation: TOKEN_A, connectionKey: key }]]);
      assert.deepEqual(
        captureSelectedRemovalTargets(stored, [selectedRow], key),
        [],
        `${label} must stay ineligible even when the capture key matches it`,
      );
    }
  });

  it("preserves selection order, copies Maps, and snapshots identity at toggle time", () => {
    const a = row("a", TOKEN_A, 100);
    const b = row("b", TOKEN_B, 100);
    const onlyB = toggleSelectedRemoval(new Map(), b, true, CONNECTION);
    const checked = toggleSelectedRemoval(onlyB, a, true, CONNECTION);
    assert.equal(onlyB.size, 1, "toggle must not mutate its input Map");
    assert.notStrictEqual(checked, onlyB);
    assert.deepEqual(
      captureSelectedRemovalTargets(checked, [a, b], CONNECTION),
      [target("b", TOKEN_B), target("a", TOKEN_A)],
      "capture preserves original selection order, not visible order",
    );

    const unchecked = toggleSelectedRemoval(checked, b, false, CONNECTION);
    assert.deepEqual([...unchecked.keys()], ["a"]);
    assert.equal(checked.size, 2, "unchecking must not mutate its input Map");

    const mutableRow = row("row-1", TOKEN_A, 100);
    const snapshotted = toggleSelectedRemoval(new Map(), mutableRow, true, CONNECTION);
    mutableRow.incarnation = TOKEN_B;
    mutableRow.addedAt = 999;
    assert.deepEqual(
      captureSelectedRemovalTargets(snapshotted, [row("row-1", TOKEN_A, 100)], CONNECTION),
      [target("row-1", TOKEN_A)],
      "later row mutation must not rewrite the selection-time snapshot",
    );
    assert.deepEqual(captureSelectedRemovalTargets(snapshotted, [mutableRow], CONNECTION), []);
    const captured = captureSelectedRemovalTargets(
      snapshotted,
      [row("row-1", TOKEN_A, 100)],
      CONNECTION,
    );
    captured[0].incarnation = TOKEN_B;
    assert.deepEqual(
      captureSelectedRemovalTargets(snapshotted, [row("row-1", TOKEN_A, 100)], CONNECTION),
      [target("row-1", TOKEN_A)],
      "returned targets must be fresh copies, not the stored entries",
    );
  });

  it("keeps the originally captured identity on a repeated toggle-on without an intervening uncheck", () => {
    const originalRow = row("row-1", TOKEN_A, 100);
    const replacementRow = row("row-1", TOKEN_B, 100);
    const checked = selectRows([originalRow], CONNECTION);
    assert.deepEqual(checked.get("row-1"), target("row-1", TOKEN_A, CONNECTION));

    const repeatedDifferentToken = toggleSelectedRemoval(checked, replacementRow, true, CONNECTION);
    assert.equal(repeatedDifferentToken.size, 1);
    assert.deepEqual(
      repeatedDifferentToken.get("row-1"),
      target("row-1", TOKEN_A, CONNECTION),
      "a repeated toggle-on with a different incarnation must keep the original identity",
    );
    assert.deepEqual(
      captureSelectedRemovalTargets(repeatedDifferentToken, [originalRow], CONNECTION),
      [target("row-1", TOKEN_A, CONNECTION)],
      "the originally captured incarnation must still capture",
    );
    assert.deepEqual(
      captureSelectedRemovalTargets(repeatedDifferentToken, [replacementRow], CONNECTION),
      [],
      "capture against the changed current row must stay ineligible",
    );
    assert.deepEqual(checked.get("row-1"), target("row-1", TOKEN_A, CONNECTION));

    const repeatedDifferentEpoch = toggleSelectedRemoval(checked, originalRow, true, CONNECTION + 1);
    assert.deepEqual(
      repeatedDifferentEpoch.get("row-1"),
      target("row-1", TOKEN_A, CONNECTION),
      "a repeated toggle-on in a different connection generation must keep the original identity",
    );
    assert.deepEqual(
      captureSelectedRemovalTargets(repeatedDifferentEpoch, [originalRow], CONNECTION + 1),
      [],
      "capture in the changed epoch must stay ineligible",
    );
    assert.deepEqual(
      captureSelectedRemovalTargets(repeatedDifferentEpoch, [originalRow], CONNECTION),
      [target("row-1", TOKEN_A, CONNECTION)],
    );

    const repeatedBoth = toggleSelectedRemoval(checked, replacementRow, true, CONNECTION + 1);
    assert.deepEqual(repeatedBoth.get("row-1"), target("row-1", TOKEN_A, CONNECTION));
    assert.deepEqual(captureSelectedRemovalTargets(repeatedBoth, [replacementRow], CONNECTION + 1), []);
    assert.deepEqual(captureSelectedRemovalTargets(repeatedBoth, [originalRow], CONNECTION + 1), []);

    for (const malformed of [
      null,
      { id: "row-1", incarnation: "not-a-uuid", connectionKey: CONNECTION },
      { id: "row-1", connectionKey: CONNECTION },
      { id: "row-1", incarnation: TOKEN_A.toUpperCase(), connectionKey: CONNECTION },
      { id: "row-1", incarnation: TOKEN_A, connectionKey: String(CONNECTION) },
    ]) {
      const badChecked = new Map([["row-1", malformed]]);
      for (const [candidateRow, candidateKey] of [
        [originalRow, CONNECTION],
        [replacementRow, CONNECTION + 1],
      ]) {
        const repeated = toggleSelectedRemoval(badChecked, candidateRow, true, candidateKey);
        assert.equal(repeated.size, 1);
        assert.deepEqual(
          repeated.get("row-1"),
          malformed,
          "a malformed existing entry must not be upgraded by a repeated toggle-on",
        );
        assert.deepEqual(captureSelectedRemovalTargets(repeated, [originalRow], CONNECTION), []);
        assert.deepEqual(captureSelectedRemovalTargets(repeated, [replacementRow], CONNECTION), []);
        assert.deepEqual(captureSelectedRemovalTargets(repeated, [replacementRow], CONNECTION + 1), []);
      }
    }

    const unchecked = toggleSelectedRemoval(repeatedDifferentToken, replacementRow, false, CONNECTION);
    assert.equal(unchecked.size, 0);
    const reselected = toggleSelectedRemoval(unchecked, replacementRow, true, CONNECTION + 1);
    assert.deepEqual(
      reselected.get("row-1"),
      target("row-1", TOKEN_B, CONNECTION + 1),
      "only an explicit uncheck followed by a check may select the new record",
    );
    assert.deepEqual(captureSelectedRemovalTargets(reselected, [replacementRow], CONNECTION + 1), [
      target("row-1", TOKEN_B, CONNECTION + 1),
    ]);
    assert.deepEqual(captureSelectedRemovalTargets(reselected, [replacementRow], CONNECTION), []);
    assert.deepEqual(captureSelectedRemovalTargets(reselected, [originalRow], CONNECTION + 1), []);
  });

  it("returns independent read-only entry copies that cannot contaminate across Maps", () => {
    const a = row("a", TOKEN_A);
    const b = row("b", TOKEN_B);
    const attemptMutations = (entry) => {
      for (const mutate of [
        () => { entry.incarnation = TOKEN_B; },
        () => { entry.id = "other"; },
        () => { entry.connectionKey = CONNECTION + 1; },
        () => { entry.extra = "x"; },
      ]) {
        try { mutate(); } catch { /* frozen entries reject writes in strict mode */ }
      }
    };

    const originalEntryA = target("a", TOKEN_A);
    const originalEntryB = target("b", TOKEN_B);
    const original = new Map([["a", originalEntryA], ["b", originalEntryB]]);
    const returned = toggleSelectedRemoval(original, b, false, CONNECTION);
    assert.deepEqual([...returned.keys()], ["a"]);
    assert.notStrictEqual(returned.get("a"), originalEntryA);
    assert.deepEqual(returned.get("a"), target("a", TOKEN_A));
    assert.equal(Object.isFrozen(returned.get("a")), true, "returned entries must be read-only");
    assert.equal(
      Object.isFrozen(originalEntryA),
      false,
      "toggle must not freeze the caller's entry in place",
    );

    attemptMutations(returned.get("a"));
    assert.deepEqual(
      originalEntryA,
      target("a", TOKEN_A),
      "mutating the returned entry must not alter the original entry",
    );
    assert.deepEqual(returned.get("a"), target("a", TOKEN_A), "returned entries must stay read-only");
    assert.deepEqual(captureSelectedRemovalTargets(original, [a, b], CONNECTION), [
      target("a", TOKEN_A),
      target("b", TOKEN_B),
    ]);
    assert.deepEqual(captureSelectedRemovalTargets(returned, [a, b], CONNECTION), [
      target("a", TOKEN_A),
    ]);

    originalEntryA.incarnation = TOKEN_B;
    assert.deepEqual(
      returned.get("a"),
      target("a", TOKEN_A),
      "mutating the original entry must not alter the returned copy",
    );
    assert.deepEqual(captureSelectedRemovalTargets(returned, [a], CONNECTION), [
      target("a", TOKEN_A),
    ]);

    const first = toggleSelectedRemoval(new Map(), a, true, CONNECTION);
    const firstEntry = first.get("a");
    assert.equal(Object.isFrozen(firstEntry), true, "newly captured entries must be read-only");
    assert.deepEqual(firstEntry, target("a", TOKEN_A));
    const second = toggleSelectedRemoval(first, b, true, CONNECTION);
    assert.notStrictEqual(second.get("a"), firstEntry);
    assert.deepEqual(second.get("a"), target("a", TOKEN_A));
    assert.equal(Object.isFrozen(second.get("a")), true);
    assert.equal(Object.isFrozen(second.get("b")), true);
    attemptMutations(second.get("a"));
    attemptMutations(first.get("a"));
    assert.deepEqual(firstEntry, target("a", TOKEN_A));
    assert.deepEqual(second.get("a"), target("a", TOKEN_A));
    assert.deepEqual(captureSelectedRemovalTargets(first, [a], CONNECTION), [
      target("a", TOKEN_A),
    ]);
    assert.deepEqual(captureSelectedRemovalTargets(second, [a, b], CONNECTION), [
      target("a", TOKEN_A),
      target("b", TOKEN_B),
    ]);

    for (const malformed of [
      null,
      undefined,
      7,
      "row-1",
      {},
      [],
      { id: "a", incarnation: "not-a-uuid", connectionKey: CONNECTION },
      { id: "a", incarnation: TOKEN_A },
      { id: "other", incarnation: TOKEN_A, connectionKey: CONNECTION },
    ]) {
      const input = new Map([["a", malformed], ["b", target("b", TOKEN_B)]]);
      const out = toggleSelectedRemoval(input, b, false, CONNECTION);
      assert.deepEqual([...out.keys()], ["a"]);
      assert.deepEqual(
        captureSelectedRemovalTargets(out, [a, b], CONNECTION),
        [],
        "malformed entries must stay ineligible after copying",
      );
      const outEntry = out.get("a");
      if (outEntry !== null && typeof outEntry === "object") {
        assert.equal(Object.isFrozen(outEntry), true);
        attemptMutations(outEntry);
        assert.deepEqual(input.get("a"), malformed, "attempts on the copy must not alter the input entry");
        assert.deepEqual(
          captureSelectedRemovalTargets(out, [a, b], CONNECTION),
          [],
          "mutation attempts must not make a malformed entry valid",
        );
      }
    }
  });
});
