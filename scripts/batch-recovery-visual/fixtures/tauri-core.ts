// CI-only synthetic Tauri IPC fixture. Aliased in place of
// "@tauri-apps/api/core" ONLY by vite.visual.config.ts; product builds keep
// the real Tauri API untouched. The real NativeQueueController drives this
// invoke function exactly as it drives Tauri's in production.
//
// Behavior is fixed and label-based (see sample.json): the accepted line is
// queued, the uncertain signed line throws "timeout" on its first attempt
// only (so the controller stops the batch ambiguous and never sends the
// tail), and every later attempt is queued. No daemon, files, or network.
import sample from "./sample.json";

type Label = "accepted" | "invalid" | "uncertain" | "tail" | "draftExtra" | "unknown";

const LABEL_BY_URL = new Map<string, Label>([
  [sample.accepted, "accepted"],
  [sample.invalid, "invalid"],
  [sample.uncertain, "uncertain"],
  [sample.tail, "tail"],
  [sample.draftExtra, "draftExtra"],
]);

interface VisualProofCall {
  command: string;
  label: string;
}

const calls: VisualProofCall[] = [];
const uncertainAttempts = { count: 0 };
let admissionSeq = 0;

function record(command: string, url: unknown): string {
  const label = typeof url === "string" ? (LABEL_BY_URL.get(url) ?? "unknown") : "unknown";
  calls.push({ command, label });
  return label;
}

function fakeAdmissionId(): string {
  admissionSeq += 1;
  const tail = admissionSeq.toString(16).padStart(12, "0");
  return `01234567-89ab-4cde-8fab-${tail}`;
}

function addOutcome(label: string): unknown {
  if (label === "uncertain") {
    uncertainAttempts.count += 1;
    if (uncertainAttempts.count === 1) {
      // First attempt: outcome unknowable. The controller must classify this
      // ambiguous, stop the batch, and keep the full line out of the draft.
      throw "timeout";
    }
  }
  return { status: "queued", id: "dl-visual-proof", hashRecorded: true };
}

// Counts/labels only ever leave the page (args are never exposed), so the
// signed sample values cannot leak into manifests or diagnostics.
const proof = { calls, uncertainAttempts };
(window as unknown as { __VISUAL_PROOF__: typeof proof }).__VISUAL_PROOF__ = proof;

export async function invoke(command: string, args?: Record<string, unknown>): Promise<unknown> {
  switch (command) {
    case "start_managed_surge":
    case "connect_surge":
      record(command, undefined);
      return [];
    case "disconnect_surge":
      record(command, undefined);
      return { ok: true };
    case "list_downloads_snapshot":
      record(command, undefined);
      return { epoch: 1, streamSeq: 0, items: [] };
    case "list_downloads":
      record(command, undefined);
      return [];
    case "start_progress_stream":
      record(command, undefined);
      return undefined;
    case "get_global_rate_limit":
      record(command, undefined);
      return 0;
    case "get_max_concurrent_downloads":
      record(command, undefined);
      return 3;
    case "get_default_download_dir":
      record(command, undefined);
      return "";
    case "get_automatic_hash_settings":
      record(command, undefined);
      return { defaultEnabled: false };
    case "set_automatic_hash_default":
      record(command, undefined);
      return { defaultEnabled: args?.enabled === true };
    case "get_download_hashes":
    case "refresh_download_hashes":
      record(command, undefined);
      return [];
    case "reserve_correlated_admission":
      record(command, undefined);
      return { id: fakeAdmissionId() };
    case "release_correlated_admission":
      record(command, undefined);
      return undefined;
    case "check_correlated_admission":
      record(command, undefined);
      return { advisory: true, status: "inconclusive" };
    case "add_correlated_admission": {
      const label = record(command, args?.url);
      return addOutcome(label);
    }
    case "add_download_with_options": {
      const label = record(command, args?.url);
      const outcome = addOutcome(label) as { status: string; id: string };
      return { ...outcome, hashRecorded: args?.hash === true };
    }
    case "add_download": {
      const label = record(command, args?.url);
      return addOutcome(label);
    }
    default:
      record(`unexpected:${command}`, undefined);
      throw "unexpectedCommand";
  }
}
