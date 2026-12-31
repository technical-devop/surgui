export interface FocusableTarget {
  focus(): void;
}

export type OrderedRecoveryKind = "ambiguous" | "recoverable";

export interface OrderedRecoveryLine {
  line: string;
  kind: OrderedRecoveryKind;
}

export interface UnconfirmedRestoreEntry {
  line: string;
  laterLines: string[];
}

export interface RecoveryLineQueues {
  ambiguous: readonly string[];
  recoverable?: readonly string[];
  unsent?: readonly string[];
  rejected?: readonly string[];
}

export function orderedRecoveryLines(
  results: ReadonlyArray<{ status: string }>,
  queues: RecoveryLineQueues,
): OrderedRecoveryLine[] {
  const ambiguous = [...queues.ambiguous];
  const recoverable = queues.recoverable ? [...queues.recoverable] : null;
  const unsent = queues.unsent ? [...queues.unsent] : null;
  const rejected = queues.rejected ? [...queues.rejected] : null;
  const ordered: OrderedRecoveryLine[] = [];
  for (const result of results) {
    if (result.status === "ambiguous") {
      const line = ambiguous.shift();
      if (line !== undefined) ordered.push({ line, kind: "ambiguous" });
      continue;
    }
    let line: string | undefined;
    if (result.status === "unattempted") {
      line = unsent ? unsent.shift() : recoverable?.shift();
    } else if (result.status === "invalid" || result.status === "failed") {
      line = rejected ? rejected.shift() : recoverable?.shift();
    }
    if (line !== undefined) ordered.push({ line, kind: "recoverable" });
  }
  return ordered;
}

export function buildUnconfirmedRestoreEntries(
  ordered: readonly OrderedRecoveryLine[],
): UnconfirmedRestoreEntry[] {
  const entries: UnconfirmedRestoreEntry[] = [];
  for (let index = 0; index < ordered.length; index++) {
    const entry = ordered[index];
    if (entry.kind !== "ambiguous") continue;
    entries.push({
      line: entry.line,
      laterLines: ordered.slice(index + 1).map((later) => later.line),
    });
  }
  return entries;
}

export interface UnconfirmedRestoreInput {
  draft: string;
  unconfirmed: string[];
  entries?: readonly UnconfirmedRestoreEntry[];
  confirmed: boolean;
  busy: boolean;
}

export interface UnconfirmedRestoreOutcome {
  applied: boolean;
  draft: string;
  remaining: string[];
}

interface DraftLine {
  start: number;
  text: string;
  lineBreak: string;
}

function scanDraftLines(draft: string): DraftLine[] {
  const lines: DraftLine[] = [];
  let start = 0;
  while (start < draft.length) {
    let end = start;
    while (end < draft.length && draft[end] !== "\n" && draft[end] !== "\r") end += 1;
    let lineBreak = "";
    if (end < draft.length) {
      if (draft[end] === "\r" && draft[end + 1] === "\n") lineBreak = "\r\n";
      else lineBreak = draft[end];
    }
    lines.push({ start, text: draft.slice(start, end), lineBreak });
    start = end + lineBreak.length;
  }
  return lines;
}

function detectNewline(draft: string): string {
  const index = draft.search(/\r\n|\r|\n/);
  if (index === -1) return "\n";
  if (draft.startsWith("\r\n", index)) return "\r\n";
  return draft[index];
}

function appendRestoredLine(draft: string, line: string): string {
  const separator = draft.length > 0 && !draft.endsWith("\n") ? "\n" : "";
  return `${draft}${separator}${line}`;
}

function restoreLines(draft: string, input: UnconfirmedRestoreInput): string {
  const draftLines = scanDraftLines(draft);
  const seen = new Set<string>();
  const firstDraftIndex = new Map<string, number>();
  for (let index = 0; index < draftLines.length; index++) {
    const trimmed = draftLines[index].text.trim();
    if (trimmed.length === 0) continue;
    seen.add(trimmed);
    if (!firstDraftIndex.has(trimmed)) firstDraftIndex.set(trimmed, index);
  }

  const inserts: boolean[] = new Array(input.unconfirmed.length).fill(false);
  for (let index = 0; index < input.unconfirmed.length; index++) {
    const trimmed = input.unconfirmed[index].trim();
    if (trimmed.length === 0 || seen.has(trimmed)) continue;
    seen.add(trimmed);
    inserts[index] = true;
  }

  const slots: Array<number | null> = new Array(input.unconfirmed.length).fill(null);
  let nextSlot = draftLines.length;
  for (let index = input.unconfirmed.length - 1; index >= 0; index--) {
    const line = input.unconfirmed[index];
    const trimmed = line.trim();
    if (trimmed.length === 0) continue;
    const existingIndex = firstDraftIndex.get(trimmed);
    if (existingIndex !== undefined) {
      slots[index] = existingIndex;
      nextSlot = existingIndex;
      continue;
    }
    if (!inserts[index]) continue;
    const metadata = input.entries?.[index];
    const laterLines =
      metadata !== undefined && metadata.line === line ? metadata.laterLines : [];
    const laterSet = new Set(
      laterLines.map((later) => later.trim()).filter((later) => later.length > 0),
    );
    let anchorSlot: number | null = null;
    if (laterSet.size > 0) {
      for (let draftIndex = 0; draftIndex < draftLines.length; draftIndex++) {
        if (laterSet.has(draftLines[draftIndex].text.trim())) {
          anchorSlot = draftIndex;
          break;
        }
      }
    }
    const slot = anchorSlot !== null ? anchorSlot : nextSlot;
    slots[index] = slot;
    nextSlot = slot;
  }

  const insertionsBySlot = new Map<number, string[]>();
  for (let index = 0; index < input.unconfirmed.length; index++) {
    if (!inserts[index]) continue;
    const slot = slots[index];
    if (slot === null) continue;
    const pending = insertionsBySlot.get(slot);
    if (pending) pending.push(input.unconfirmed[index]);
    else insertionsBySlot.set(slot, [input.unconfirmed[index]]);
  }
  if (insertionsBySlot.size === 0) return draft;

  const newline = detectNewline(draft);
  let next = "";
  for (let index = 0; index < draftLines.length; index++) {
    const pending = insertionsBySlot.get(index);
    if (pending) {
      const lineBreak = draftLines[index].lineBreak || newline;
      for (const line of pending) next += `${line}${lineBreak}`;
    }
    next += draftLines[index].text + draftLines[index].lineBreak;
  }
  const trailing = insertionsBySlot.get(draftLines.length);
  if (trailing) {
    for (const line of trailing) next = appendRestoredLine(next, line);
  }
  return next;
}

/**
 * Restore privately held uncertain links into the editor only after explicit
 * confirmation and only while no add operation is running. This helper only
 * edits draft text; it never submits or calls the controller. Merging preserves
 * the existing draft and skips exact lines already present.
 */
export function restoreUnconfirmedToDraft(
  input: UnconfirmedRestoreInput,
): UnconfirmedRestoreOutcome {
  if (!input.confirmed || input.busy || input.unconfirmed.length === 0) {
    return {
      applied: false,
      draft: input.draft,
      remaining: input.unconfirmed,
    };
  }
  return {
    applied: true,
    draft: restoreLines(input.draft, input),
    remaining: [],
  };
}

export type RestoreFocusStep = "open" | "cancel" | "confirmed";

export interface RestoreFocusTargets {
  trigger: FocusableTarget | null;
  cancel: FocusableTarget | null;
  editor: FocusableTarget | null;
}

/** Move focus with the confirmation state: warning opens on Cancel, closes to trigger, confirms to editor. */
export function focusRestoreStep(step: RestoreFocusStep, targets: RestoreFocusTargets): void {
  const target =
    step === "open"
      ? targets.cancel
      : step === "cancel"
        ? targets.trigger
        : targets.editor;
  target?.focus();
}
