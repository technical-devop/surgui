import type { QueueItem } from "./types.ts";

export interface SelectedPauseTarget { id: string; addedAt: number }

/** Daemon-issued immutable record identity shape; clients only relay it. */
export function validRecordIncarnation(value: unknown): value is string {
  return typeof value === "string" &&
    /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(value);
}

/** Retain the visible row name; a request number is supplementary. */
export function queueRowInspectLabel(name: string, status: string, suffix: string, percent: number, ordinal?: number): string {
  return `Inspect ${name}, status ${status}${suffix}, ${percent} percent${ordinal === undefined ? "" : `, Request ${ordinal}`}`;
}

/** A projected missing, invalid, or clamped timestamp cannot bind a selection. */
export function reliableSelectedGeneration(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value > 0 && value < Number.MAX_SAFE_INTEGER;
}

function observedGeneration(row: QueueItem): number {
  return row.selectedPauseGenerationReliable !== false && reliableSelectedGeneration(row.addedAt) ? row.addedAt : 0;
}

export function toggleSelectedGeneration(checked: Map<string, number>, row: QueueItem, next: boolean): Map<string, number> {
  const out = new Map(checked);
  if (next) out.set(row.id, observedGeneration(row));
  else out.delete(row.id);
  return out;
}

/** Keep only selections whose currently observed row still has that generation. */
export function pruneSelectedGenerations(checked: Map<string, number>, rows: QueueItem[]): Map<string, number> {
  const current = new Map<string, number | null>();
  for (const row of rows) {
    current.set(row.id, current.has(row.id) ? null : observedGeneration(row));
  }
  return new Map([...checked].filter(([id, generation]) => current.has(id) && current.get(id) === generation));
}

/** Capture filter scope at click time. Callers must reject partial captures. */
export function captureVisibleSelection(checked: Map<string, number>, visible: QueueItem[]): SelectedPauseTarget[] {
  return visible.filter(row => checked.has(row.id) && observedGeneration(row) !== 0 && checked.get(row.id) === observedGeneration(row))
    .map(row => ({ id: row.id, addedAt: row.addedAt }));
}

/** Project captured request ordinals only onto uniquely matching visible rows. */
export function visibleRequestOrdinals(
  results: readonly SelectedPauseTarget[],
  rows: readonly QueueItem[],
  visible: readonly QueueItem[],
  previousConnection: boolean,
): Map<string, number> {
  const ordinals = new Map<string, number>();
  if (previousConnection) return ordinals;
  const rowCounts = new Map<string, number>();
  const resultCounts = new Map<string, number>();
  for (const row of rows) rowCounts.set(row.id, (rowCounts.get(row.id) ?? 0) + 1);
  for (const result of results) resultCounts.set(result.id, (resultCounts.get(result.id) ?? 0) + 1);
  const visibleById = new Map(visible.map(row => [row.id, row]));
  results.forEach((result, index) => {
    const row = visibleById.get(result.id);
    if (row && rowCounts.get(result.id) === 1 && resultCounts.get(result.id) === 1 &&
        row.selectedPauseGenerationReliable === true && reliableSelectedGeneration(result.addedAt) &&
        row.addedAt === result.addedAt) ordinals.set(result.id, index + 1);
  });
  return ordinals;
}

/** Display only a bounded name, never an apparent URL, path or identifier. */
export function safeSelectedName(name: string, id: string): string {
  const clean = name.replace(/[\u0000-\u001f\u007f-\u009f\u200e\u200f\u202a-\u202e\u2066-\u2069]/g, "").trim();
  if (!clean || (id && clean.toLocaleLowerCase().includes(id.toLocaleLowerCase())) ||
      /[:/\\@?#]/.test(clean) || /\bwww\./i.test(clean) ||
      /\b[a-z0-9-]+\.(?:com|net|org|io|dev|test|local|edu|gov)\b/i.test(clean)) return "Download";
  // A bare hostname is indistinguishable from a filename with an extension.
  // Alter dots so even that ambiguous case is not displayed as a raw URL.
  return Array.from(clean.replace(/\./g, "·")).slice(0, 80).join("");
}
