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
