// CI-only synthetic replacement for "@tauri-apps/plugin-dialog".
// The proof never opens the folder picker; if it somehow did, the dialog is
// a cancellation (null), never a real native dialog or filesystem access.
export async function open(): Promise<null> {
  return null;
}
