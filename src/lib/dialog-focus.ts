/**
 * Pure Tab-cycle decision for a dialog fallback without native modal focus
 * containment. Returns the index to focus, or -1 when the dialog itself must
 * keep focus because no focusable descendant is available (for example while
 * every action button is disabled during submission).
 */
export function trapFocusIndex(
  count: number,
  activeIndex: number,
  shiftKey: boolean,
): number {
  if (count <= 0) return -1;
  if (activeIndex < 0 || activeIndex >= count) {
    return shiftKey ? count - 1 : 0;
  }
  if (shiftKey) return activeIndex === 0 ? count - 1 : activeIndex - 1;
  return activeIndex === count - 1 ? 0 : activeIndex + 1;
}

/**
 * Make the page behind a fallback dialog truly non-interactive.
 *
 * `root` is the element that contains the dialog (not the dialog itself). Every
 * sibling along the ancestor chain is marked `inert`, so the background can be
 * neither clicked nor focused/screen-read while the fallback is open. Elements
 * that were already inert are left alone, and the returned list contains only
 * the elements this call changed so they can be restored exactly.
 *
 * A real `showModal()` dialog does not need this: the UA puts it in the top
 * layer and makes the rest of the document inert for us.
 */
export function inertDialogBackground(root: HTMLElement | null): HTMLElement[] {
  if (!root) return [];
  const inerted: HTMLElement[] = [];
  let node: HTMLElement | null = root;
  while (node && node.parentElement) {
    const parent: HTMLElement = node.parentElement;
    for (const sibling of Array.from(parent.children)) {
      if (sibling === node) continue;
      const candidate = sibling as HTMLElement;
      // `inert` is only defined on HTML elements; skip SVG and other nodes.
      if (typeof candidate.inert === "boolean" && !candidate.inert) {
        candidate.inert = true;
        inerted.push(candidate);
      }
    }
    node = parent;
  }
  return inerted;
}

/** Undo exactly what {@link inertDialogBackground} changed. */
export function restoreDialogBackground(elements: HTMLElement[]): void {
  for (const element of elements) {
    try {
      element.inert = false;
    } catch {
      // Detached/read-only nodes have nothing to restore.
    }
  }
}
