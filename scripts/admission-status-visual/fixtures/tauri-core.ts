// CI-only synthetic Tauri IPC fixture. Aliased in place of
// "@tauri-apps/api/core" ONLY by vite.visual.config.ts; product builds keep
// the real Tauri API untouched. The real NativeQueueController drives this
// invoke function exactly as it drives Tauri's in production.
//
// Behavior is fixed and correlation-based: reserve_correlated_admission
// issues a synthetic id, add_correlated_admission for the ambiguous sample
// line always throws (so the controller retains one ambiguous admission
// notice), and check/release_correlated_admission are matched against the
// ids this fixture issued. The capture script arms the NEXT check/release
// through window.__VISUAL_PROOF__.control (hold / fail / canned status)
// and then clicks the real buttons in App.svelte; this fixture never
// touches the DOM and never fabricates a screenshot. No daemon, files, or
// network. Args (URLs, admission ids) are never exposed: only command
// names, labels, and bounded matched/unmatched counts leave the page.
//
// The independent queue scenario is gated the same way: snapshots stay
// empty (the existing admission proof, unchanged) until the capture arms
// enableQueueScenario(), after which list_downloads_snapshot returns the
// two synthetic rows in sample.json (a snapshotEpoch the real controller
// can fence selected Pause against) and pause_from_queue_snapshot can be
// held, then released as a pause ACK echoing the held row id internally.
// Queue row ids never leave this module: pause calls are recorded only as
// the bounded labels "chosen" / "other" / "unknown".
import sample from "./sample.json";

type Label = "ambiguous" | "unknown";

const LABEL_BY_URL = new Map<string, Label>([[sample.ambiguous, "ambiguous"]]);

// Independent queue scenario rows (sample.json, single source shared with
// the capture script). Row 0 is the chosen row; the other row must never
// receive a pause call. QUEUE_EPOCH is the snapshot epoch the real
// controller fences pause_from_queue_snapshot against.
const QUEUE_EPOCH = 7;
const QUEUE_ROWS = sample.queueRows;
const CHOSEN_QUEUE_ID = QUEUE_ROWS[0]?.id ?? "";
let queueScenarioEnabled = false;

interface VisualProofCall {
  command: string;
  label: string;
}

interface AdmissionCounts {
  reserve: number;
  addMatched: number;
  addUnmatched: number;
  checkMatched: number;
  checkUnmatched: number;
  releaseMatched: number;
  releaseUnmatched: number;
}

const calls: VisualProofCall[] = [];
const admission: AdmissionCounts = {
  reserve: 0,
  addMatched: 0,
  addUnmatched: 0,
  checkMatched: 0,
  checkUnmatched: 0,
  releaseMatched: 0,
  releaseUnmatched: 0,
};
const reservedIds = new Set<string>();
const ambiguousIds = new Set<string>();
const labelById = new Map<string, Label>();
let admissionSeq = 0;

type HeldCheck = { resolve: (value: unknown) => void };
type HeldRelease = { id: string; resolve: (value: unknown) => void };
type HeldQueuePause = { id: string; resolve: (value: unknown) => void };
const heldChecks: HeldCheck[] = [];
const heldReleases: HeldRelease[] = [];
const heldQueuePauses: HeldQueuePause[] = [];
let holdCheckArmed = false;
let nextCheckStatus: string | null = null;
let failReleaseArmed = false;
let holdReleaseArmed = false;
let holdQueuePauseArmed = false;

function record(command: string, label: string): void {
  calls.push({ command, label });
}

function recordUnknown(command: string): void {
  record(command, "unknown");
}

function labelForUrl(url: unknown): Label {
  return typeof url === "string" ? (LABEL_BY_URL.get(url) ?? "unknown") : "unknown";
}

function fakeAdmissionId(): string {
  admissionSeq += 1;
  const tail = admissionSeq.toString(16).padStart(12, "0");
  return `01234567-89ab-4cde-8fab-${tail}`;
}

function stringArg(args: Record<string, unknown> | undefined, key: string): string | null {
  const value = args?.[key];
  return typeof value === "string" ? value : null;
}

function addOutcome(label: string): unknown {
  if (label === "ambiguous") {
    // The one ambiguous attempt: outcome unknowable, so the controller must
    // retain a notice and keep the full line out of the draft.
    throw "timeout";
  }
  return { status: "queued", id: "dl-visual-proof", hashRecorded: true };
}

// Counts/labels only ever leave the page (args are never exposed), so the
// signed sample value and issued admission ids cannot leak into manifests
// or diagnostics. `control` arms the mock for the NEXT real button click;
// it never renders or mutates App state directly.
const control = {
  holdNextCheck(): void {
    holdCheckArmed = true;
    nextCheckStatus = null;
  },
  setNextCheckStatus(status: string): void {
    nextCheckStatus = status;
    holdCheckArmed = false;
  },
  releaseHeldCheck(status: string): void {
    const held = heldChecks.shift();
    if (held) held.resolve({ advisory: true, status });
  },
  failNextRelease(): void {
    failReleaseArmed = true;
  },
  holdNextRelease(): void {
    holdReleaseArmed = true;
  },
  releaseHeldRelease(): void {
    const held = heldReleases.shift();
    if (held) {
      ambiguousIds.delete(held.id);
      held.resolve(undefined);
    }
  },
  settleAllHeld(): void {
    while (heldChecks.length > 0) {
      const held = heldChecks.shift() as HeldCheck;
      held.resolve({ advisory: true, status: "inconclusive" });
    }
    while (heldReleases.length > 0) {
      const held = heldReleases.shift() as HeldRelease;
      ambiguousIds.delete(held.id);
      held.resolve(undefined);
    }
    while (heldQueuePauses.length > 0) {
      const held = heldQueuePauses.shift() as HeldQueuePause;
      held.resolve({ acknowledged: true, action: "pause", id: held.id });
    }
  },
  heldCounts(): { checks: number; releases: number; pauses: number } {
    return {
      checks: heldChecks.length,
      releases: heldReleases.length,
      pauses: heldQueuePauses.length,
    };
  },
  // Queue scenario arming only: the next list_downloads_snapshot (driven by
  // the real Refresh button) returns the synthetic rows, and the next
  // pause_from_queue_snapshot can be held / released as an ACK. This never
  // renders or mutates App state directly.
  enableQueueScenario(): void {
    queueScenarioEnabled = true;
  },
  holdNextQueuePause(): void {
    holdQueuePauseArmed = true;
  },
  releaseHeldQueuePause(): void {
    const held = heldQueuePauses.shift();
    if (held) held.resolve({ acknowledged: true, action: "pause", id: held.id });
  },
};

const proof = { calls, admission, control };
(window as unknown as { __VISUAL_PROOF__: typeof proof }).__VISUAL_PROOF__ = proof;

export async function invoke(command: string, args?: Record<string, unknown>): Promise<unknown> {
  switch (command) {
    case "start_managed_surge":
    case "connect_surge":
      recordUnknown(command);
      return [];
    case "disconnect_surge":
      recordUnknown(command);
      return { ok: true };
    case "list_downloads_snapshot":
      recordUnknown(command);
      if (queueScenarioEnabled) {
        return {
          epoch: QUEUE_EPOCH,
          streamSeq: 0,
          items: QUEUE_ROWS.map((row) => ({ ...row })),
        };
      }
      return { epoch: 1, streamSeq: 0, items: [] };
    case "list_downloads":
      recordUnknown(command);
      return [];
    case "start_progress_stream":
      recordUnknown(command);
      return undefined;
    case "get_global_rate_limit":
      recordUnknown(command);
      return 0;
    case "get_max_concurrent_downloads":
      recordUnknown(command);
      return 3;
    case "get_default_download_dir":
      recordUnknown(command);
      return "";
    case "get_automatic_hash_settings":
      recordUnknown(command);
      return { defaultEnabled: false };
    case "set_automatic_hash_default":
      recordUnknown(command);
      return { defaultEnabled: args?.enabled === true };
    case "get_download_hashes":
    case "refresh_download_hashes":
      recordUnknown(command);
      return [];
    case "reserve_correlated_admission": {
      recordUnknown(command);
      admission.reserve += 1;
      const id = fakeAdmissionId();
      reservedIds.add(id);
      return { id };
    }
    case "add_correlated_admission": {
      const label = labelForUrl(args?.url);
      const id = stringArg(args, "id");
      if (id !== null && reservedIds.has(id)) {
        reservedIds.delete(id);
        labelById.set(id, label);
        if (label === "ambiguous") ambiguousIds.add(id);
        admission.addMatched += 1;
      } else {
        admission.addUnmatched += 1;
      }
      record(command, label);
      return addOutcome(label);
    }
    case "check_correlated_admission": {
      const id = stringArg(args, "id");
      const matched = id !== null && ambiguousIds.has(id);
      if (matched) admission.checkMatched += 1;
      else admission.checkUnmatched += 1;
      record(command, matched && id !== null ? (labelById.get(id) ?? "unknown") : "unknown");
      if (holdCheckArmed) {
        holdCheckArmed = false;
        return new Promise<unknown>((resolve) => {
          heldChecks.push({ resolve });
        });
      }
      const status = nextCheckStatus ?? "inconclusive";
      nextCheckStatus = null;
      return { advisory: true, status };
    }
    case "release_correlated_admission": {
      const id = stringArg(args, "id");
      const matched = id !== null && ambiguousIds.has(id);
      if (matched) admission.releaseMatched += 1;
      else admission.releaseUnmatched += 1;
      record(command, matched && id !== null ? (labelById.get(id) ?? "unknown") : "unknown");
      if (failReleaseArmed) {
        failReleaseArmed = false;
        throw "synthetic release failure";
      }
      if (holdReleaseArmed) {
        holdReleaseArmed = false;
        const releaseId = id ?? "";
        return new Promise<unknown>((resolve) => {
          heldReleases.push({ id: releaseId, resolve });
        });
      }
      if (id !== null) ambiguousIds.delete(id);
      return undefined;
    }
    case "add_download_with_options": {
      const label = labelForUrl(args?.url);
      record(command, label);
      const outcome = addOutcome(label) as { status: string; id: string };
      return { ...outcome, hashRecorded: args?.hash === true };
    }
    case "add_download": {
      const label = labelForUrl(args?.url);
      record(command, label);
      return addOutcome(label);
    }
    case "pause_from_queue_snapshot": {
      const id = stringArg(args, "id");
      const epochMatches = args?.snapshotEpoch === QUEUE_EPOCH;
      const label =
        epochMatches && id === CHOSEN_QUEUE_ID
          ? "chosen"
          : epochMatches && QUEUE_ROWS.some((row) => row.id === id)
            ? "other"
            : "unknown";
      record(command, label);
      if (label === "unknown") throw "synthetic queue pause unmatched";
      if (holdQueuePauseArmed) {
        holdQueuePauseArmed = false;
        const pauseId = id ?? "";
        return new Promise<unknown>((resolve) => {
          heldQueuePauses.push({ id: pauseId, resolve });
        });
      }
      return { acknowledged: true, action: "pause", id };
    }
    default:
      record(`unexpected:${command}`, "unknown");
      throw "unexpectedCommand";
  }
}
