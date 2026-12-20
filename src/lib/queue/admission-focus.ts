export interface FocusableTarget {
  focus(): void;
}

export interface AdmissionFocusControl extends FocusableTarget {
  handle: string;
  disabled?: boolean;
}

export interface AdmissionFocusSnapshot {
  handles: readonly string[];
  controls: readonly AdmissionFocusControl[];
  addInput: FocusableTarget | null;
}

/**
 * Move keyboard focus after a dismissal removes its notice. Focus survives on
 * the next notice's usable control (then earlier notices in reverse order),
 * or falls back to the Add input when no notice control remains.
 */
export function focusAfterAdmissionDismiss(
  dismissedHandle: string,
  snapshot: AdmissionFocusSnapshot,
): FocusableTarget | null {
  const order = snapshot.handles;
  const index = order.indexOf(dismissedHandle);
  const candidates: string[] = [];
  if (index >= 0) {
    for (let i = index + 1; i < order.length; i++) candidates.push(order[i]);
    for (let i = index - 1; i >= 0; i--) candidates.push(order[i]);
  } else {
    for (const handle of order) {
      if (handle !== dismissedHandle) candidates.push(handle);
    }
  }
  for (const handle of candidates) {
    for (const control of snapshot.controls) {
      if (control.handle !== handle || control.disabled) continue;
      control.focus();
      return control;
    }
  }
  if (snapshot.addInput) {
    snapshot.addInput.focus();
    return snapshot.addInput;
  }
  return null;
}
