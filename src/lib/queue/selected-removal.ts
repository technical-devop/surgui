import type { QueueItem } from "./types.ts";
import { validRecordIncarnation } from "./selected-pause.ts";

/**
 * Identity captured for one checkbox-selected record at selection time:
 * the row id, its exact daemon-issued incarnation, and the connection
 * generation on which it was selected. Only in-memory primitives are
 * copied out of the row; nothing here persists, logs, or carries paths.
 */
export interface SelectedRemovalTarget {
  id: string;
  incarnation: string;
  connectionKey: number;
}

export type SelectedRemovalChecked = Map<string, SelectedRemovalTarget>;

/**
 * A connection generation is usable only as a positive safe integer below
 * `Number.MAX_SAFE_INTEGER`. The maximum itself is intentionally rejected
 * as a conservative fail-closed boundary; that rejection is not evidence
 * that the connection counter is clamped. Unknown, fractional, non-number,
 * zero/negative, and disconnected (initial 0) values fail closed.
 */
function validConnectionKey(value: unknown): value is number {
  return (
    typeof value === "number" &&
    Number.isSafeInteger(value) &&
    value > 0 &&
    value < Number.MAX_SAFE_INTEGER
  );
}

function validId(value: unknown): value is string {
  return typeof value === "string" && value.length > 0;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/**
 * Independent, read-only copy of one stored entry. Object entries are
 * shallow-copied (their fields are primitives) and frozen, so writes
 * through the returned Map cannot alter the input Map's entries and vice
 * versa; the caller's own entry objects are never frozen or mutated.
 * Primitives are immutable and copied by value. Malformed values fail
 * closed: copying never invents identity, and if copying an object itself
 * throws (for example a hostile getter), an empty frozen object stands in
 * so the entry stays ineligible at capture instead of crashing toggle.
 */
function copyCheckedEntry(entry: unknown): unknown {
  if (typeof entry !== "object" || entry === null) return entry;
  try {
    const copy: unknown = Array.isArray(entry)
      ? [...entry]
      : { ...(entry as Record<string, unknown>) };
    return Object.freeze(copy);
  } catch {
    return Object.freeze({});
  }
}

function copyCheckedMap(
  checked: Map<string, SelectedRemovalTarget>,
): Map<string, SelectedRemovalTarget> {
  const out = new Map<string, SelectedRemovalTarget>();
  for (const [id, entry] of checked) {
    out.set(id, copyCheckedEntry(entry) as SelectedRemovalTarget);
  }
  return out;
}

/**
 * Snapshot the row's identity when its checkbox is selected. Unchecking
 * only ever removes that id. A repeated toggle-on for an id that is
 * already selected is a no-op: the originally captured incarnation and
 * connection generation are kept exactly (even if the stored entry is
 * malformed), so a later row incarnation or generation can never silently
 * retarget the selection; only an explicit uncheck followed by a check
 * may select the new record. A malformed row, missing/invalid
 * incarnation, or invalid connection generation adds nothing (the
 * returned copy is unchanged), so identity can never be invented at
 * toggle time. The input Map is never mutated, and every entry in the
 * returned Map is an independent frozen copy.
 */
export function toggleSelectedRemoval(
  checked: Map<string, SelectedRemovalTarget>,
  row: QueueItem,
  next: boolean,
  connectionKey: number,
): Map<string, SelectedRemovalTarget> {
  if (!(checked instanceof Map)) return new Map();
  const out = copyCheckedMap(checked);
  const rowId: unknown = isRecord(row) ? row.id : undefined;
  if (!validId(rowId)) return out;
  if (!next) {
    out.delete(rowId);
    return out;
  }
  if (out.has(rowId)) return out;
  if (!validConnectionKey(connectionKey)) return out;
  const incarnation: unknown = isRecord(row) ? row.incarnation : undefined;
  if (!validRecordIncarnation(incarnation)) return out;
  out.set(
    rowId,
    Object.freeze({ id: rowId, incarnation, connectionKey }) as SelectedRemovalTarget,
  );
  return out;
}

/**
 * Revalidate every captured selection against the latest visible rows, in
 * original selection (Map insertion) order. A target is emitted only when
 * the stored entry is well formed, its connection generation still equals
 * the current valid generation, exactly one visible row carries the id,
 * and that row's incarnation is still the captured one. Identity is never
 * derived or refreshed from a later row, and `addedAt` plays no part:
 * the daemon incarnation is the record identity. Stale, malformed,
 * disconnected, hidden, or duplicate-id selections are dropped silently.
 */
export function captureSelectedRemovalTargets(
  checked: Map<string, SelectedRemovalTarget>,
  visible: readonly QueueItem[],
  connectionKey: number,
): SelectedRemovalTarget[] {
  if (!validConnectionKey(connectionKey)) return [];
  if (!(checked instanceof Map) || !Array.isArray(visible)) return [];

  const visibleById = new Map<string, Record<string, unknown>>();
  const duplicateIds = new Set<string>();
  for (const row of visible) {
    if (!isRecord(row)) continue;
    const id: unknown = row.id;
    if (!validId(id) || duplicateIds.has(id)) continue;
    if (visibleById.has(id)) {
      visibleById.delete(id);
      duplicateIds.add(id);
      continue;
    }
    visibleById.set(id, row);
  }

  const targets: SelectedRemovalTarget[] = [];
  for (const [id, entry] of checked) {
    if (!validId(id) || duplicateIds.has(id)) continue;
    if (!isRecord(entry) || entry.id !== id) continue;
    const incarnation: unknown = entry.incarnation;
    if (!validRecordIncarnation(incarnation)) continue;
    const entryConnectionKey: unknown = entry.connectionKey;
    if (!validConnectionKey(entryConnectionKey) || entryConnectionKey !== connectionKey) continue;
    const current = visibleById.get(id);
    if (!current) continue;
    const currentIncarnation: unknown = current.incarnation;
    if (!validRecordIncarnation(currentIncarnation) || currentIncarnation !== incarnation) continue;
    targets.push({ id, incarnation, connectionKey });
  }
  return targets;
}
