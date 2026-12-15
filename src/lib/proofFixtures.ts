import type { QueueItem } from "./queue/types.ts";

/**
 * PROOF FIXTURES — preview only.
 * Synthetic rows for visual approval proof. No user data,
 * no daemon state, never persisted, never sent anywhere.
 */
export const PROOF_ITEMS: QueueItem[] = [
  {
    id: "proof-101",
    name: "surge-windows-x86_64-setup.exe",
    status: "active",
    bytesDone: 96_000_000,
    bytesTotal: 240_000_000,
    speedBps: 5_200_000,
    addedAt: 1729000101,
  },
  {
    id: "proof-102",
    name: "edge-firmware-bundle-2410.bin",
    status: "active",
    bytesDone: 18_000_000,
    bytesTotal: 96_000_000,
    speedBps: 1_400_000,
    addedAt: 1729000102,
  },
  {
    id: "proof-103",
    name: "nightly-symbols.zip",
    status: "queued",
    bytesDone: 0,
    bytesTotal: 44_000_000,
    speedBps: 0,
    addedAt: 1729000103,
  },
  {
    id: "proof-104",
    name: "region-map-tiles.pack",
    status: "paused",
    bytesDone: 30_500_000,
    bytesTotal: 61_000_000,
    speedBps: 0,
    addedAt: 1729000104,
  },
  {
    id: "proof-105",
    name: "diagnostics-2026-12-01.log",
    status: "failed",
    bytesDone: 2_100_000,
    bytesTotal: 9_400_000,
    speedBps: 0,
    addedAt: 1729000105,
    error: "Checksum mismatch on chunk 14. Retry resumes from the last good offset.",
  },
  {
    id: "proof-106",
    name: "surge-linux-x86_64.tar.gz",
    status: "completed",
    bytesDone: 198_000_000,
    bytesTotal: 198_000_000,
    speedBps: 0,
    addedAt: 1729000106,
  },
  {
    id: "proof-107",
    name: "offline-release-notes.txt",
    status: "unknown",
    bytesDone: 0,
    bytesTotal: 12_000,
    speedBps: 0,
    addedAt: 1729000107,
  },
];

export type ProofState = "queue" | "queue-selected" | "delete-dialog" | "settings";

/** Deep-linkable proof states. Every state stays clickable in the proof bar. */
export const PROOF_STATES: { id: ProofState; label: string }[] = [
  { id: "queue", label: "Queue normal" },
  { id: "queue-selected", label: "Queue multi-selected" },
  { id: "delete-dialog", label: "Delete dialog" },
  { id: "settings", label: "Settings + backups" },
];

export function proofStateFromSearch(search: string): ProofState {
  const raw = new URLSearchParams(search).get("proof");
  if (raw === "queue-selected" || raw === "delete-dialog" || raw === "settings") return raw;
  return "queue";
}
