import { mergeRecoverableLines } from "./queue.ts";

export interface FocusableTarget {
  focus(): void;
}

export interface UnconfirmedRestoreInput {
  draft: string;
  unconfirmed: string[];
  confirmed: boolean;
  busy: boolean;
}

export interface UnconfirmedRestoreOutcome {
  applied: boolean;
  draft: string;
  remaining: string[];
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
    draft: mergeRecoverableLines(input.draft, input.unconfirmed),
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
