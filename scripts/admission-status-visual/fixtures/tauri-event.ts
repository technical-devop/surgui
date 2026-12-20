// CI-only synthetic replacement for "@tauri-apps/api/event".
// Registered listeners are never invoked: the controller's polling fallback
// is the behavior under proof, and no stream frames are fabricated.
export async function listen(
  _event: string,
  _handler: (event: { payload: unknown }) => void,
): Promise<() => void> {
  return () => {};
}

export async function emit(_event: string, _payload?: unknown): Promise<void> {}
