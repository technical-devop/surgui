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
 * `complete` is false when the environment cannot guarantee that isolation:
 * the `inert` property may be missing entirely on old WebViews, or setting it
 * may not reflect back. A caller that requires real modality must then fail
 * closed (see {@link inertDialogBackground}) instead of presenting choices over
 * a still-interactive page.
 *
 * A real `showModal()` dialog does not need this: the UA puts it in the top
 * layer and makes the rest of the document inert for us.
 */
export interface InertResult {
  inerted: HTMLElement[];
  complete: boolean;
}

export function inertDialogBackgroundResult(
  root: HTMLElement | null,
): InertResult {
  const inerted: HTMLElement[] = [];
  if (!root) return { inerted, complete: true };
  const htmlElement =
    typeof HTMLElement !== "undefined" ? HTMLElement : null;
  let complete = true;
  let node: HTMLElement | null = root;
  while (node && node.parentElement) {
    const parent: HTMLElement = node.parentElement;
    for (const sibling of Array.from(parent.children)) {
      if (sibling === node) continue;
      const candidate = sibling as HTMLElement;
      // `inert` is only defined on HTML elements; leave SVG/other namespaces
      // alone rather than treating them as an unsupported environment.
      if (htmlElement && !(candidate instanceof htmlElement)) continue;
      // Missing `inert` is exactly the old-WebView case this fallback cannot
      // paper over: the background would stay interactive and focusable.
      if (!("inert" in candidate)) {
        complete = false;
        continue;
      }
      if (typeof candidate.inert !== "boolean") {
        complete = false;
        continue;
      }
      if (!candidate.inert) {
        try {
          candidate.inert = true;
        } catch {
          complete = false;
          continue;
        }
        // Verify the property actually reflects; a non-reflective shim cannot
        // prove the background is isolated.
        if (candidate.inert !== true) {
          complete = false;
          try {
            candidate.inert = false;
          } catch {
            // Nothing further to restore.
          }
          continue;
        }
        inerted.push(candidate);
      } else if (candidate.inert !== true) {
        complete = false;
      }
    }
    node = parent;
  }
  return { inerted, complete };
}

/** Array-only compatibility wrapper for callers that do not need the check. */
export function inertDialogBackground(root: HTMLElement | null): HTMLElement[] {
  return inertDialogBackgroundResult(root).inerted;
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
