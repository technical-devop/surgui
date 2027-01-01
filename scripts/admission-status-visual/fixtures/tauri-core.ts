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
//
// The independent retire scenario is gated by enableRetireScenario(). It
// serves the same synthetic rows with valid daemon-issued incarnation tokens
// and a snapshot epoch, models missing/malformed legacy identities and a
// controlled same-ID replacement, bumps its snapshot epoch on
// disconnect/managed reconnect, and bounds retire_from_queue_snapshot to one
// held slot plus ACK / rejected / ambiguous replies. Retirement calls are
// recorded only as bounded match labels; ids, incarnations, and raw fixture
// errors never leave the page. The first list_downloads_snapshot invoked
// after an ACK actually applies its row mutation is labelled
// "post-ack-first-observed" (all other snapshots stay "unknown"); this
// tags invocation timing only and does not identify the caller, so a
// concurrent scheduled poll could supply that first observed read. The
// malformed variant also carries a distinct synthetic speed so the rendered
// malformed snapshot is DOM-distinguishable from the preceding missing one.
import sample from "./sample.json";

type Label = "ambiguous" | "collision" | "unknown";
type RetireVariant = "supported" | "replaced" | "missing" | "malformed";
type RetireOutcome = "ack" | "reject" | "ambiguous";
type RetireLabel =
  | "chosen"
  | "other"
  | "stale-token"
  | "stale-epoch"
  | "unsupported"
  | "malformed"
  | "missing"
  | "unknown";

const LABEL_BY_URL = new Map<string, Label>([[sample.ambiguous, "ambiguous"]]);

// Independent collision prompt scenario. The capture script supplies the
// synthetic entered URL and filename through control.enableCollisionScenario;
// this fixture only returns a valid one-use challenge through the real
// correlated-add IPC path and records bounded decision labels.
let collisionEnteredUrl: string | null = null;
let collisionFilename: string | null = null;
let collisionHandleSeq = 0;

// Independent queue scenario rows (sample.json, single source shared with
// the capture script). Row 0 is the chosen row; the other row must never
// receive a pause call. QUEUE_EPOCH is the snapshot epoch the real
// controller fences pause_from_queue_snapshot against.
const QUEUE_EPOCH = 7;
const QUEUE_ROWS = sample.queueRows;
const CHOSEN_QUEUE_ID = QUEUE_ROWS[0]?.id ?? "";
let queueScenarioEnabled = false;

// Independent conditional record-retirement scenario. The daemon capability
// is represented the way the current product contract exposes it: a valid
// immutable incarnation on a supported row snapshot plus a matching
// retire_from_queue_snapshot ACK path. Legacy/malformed rows omit or corrupt
// that binding, so the UI must fail closed before IPC.
const RETIRE_BASE_EPOCH = 11;
const MAX_SELECTED_RETIRE_ROWS = 2;
const SELECTED_RETIRE_ROWS = QUEUE_ROWS.slice(0, MAX_SELECTED_RETIRE_ROWS);
const RETIRE_REPLACEMENT_NAME = sample.retire.replacementName;
const RETIRE_REPLACEMENT_INCARNATION = sample.retire.replacementIncarnation;
const RETIRE_MALFORMED_INCARNATION = sample.retire.malformedIncarnation;
// DOM-visible barrier marker only: the malformed row renders at this speed
// while missing/supported rows render their fixture speed, so capture can
// prove the malformed snapshot (not stale missing state) was rendered.
const RETIRE_MALFORMED_SPEED_BPS = sample.retire.malformedSpeedBps ?? 4200000;
const RETIRE_REJECTED_RAW_ERROR = sample.retire.rejectedRawError;
let retireScenarioEnabled = false;
let selectedRetireEnabled = false;
let retireVariant: RetireVariant = "supported";
let retireEpoch = RETIRE_BASE_EPOCH;
let retireGeneration = 0;
let retireRows: Array<Record<string, unknown>> = [];
let holdRetireArmed = false;
let nextRetireOutcome: RetireOutcome = "ack";
const MAX_SELECTED_RETIRE_OUTCOMES = 2;
let selectedRetireOutcomes: RetireOutcome[] = [];
const SELECTED_RETIRE_IDS = new Set(
  SELECTED_RETIRE_ROWS.map((row) => row.id).filter(
    (id): id is string => typeof id === "string" && id.length > 0,
  ),
);
// Set only when a retire ACK actually mutates retireRows; consumed by the
// first subsequent snapshot invocation, whichever caller issues it (see
// header comment).
let postAckFirstObservedPending = false;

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
const collisionIds = new Set<string>();
const labelById = new Map<string, Label>();
let admissionSeq = 0;

type HeldCheck = { resolve: (value: unknown) => void };
type HeldRelease = { id: string; resolve: (value: unknown) => void };
type HeldQueuePause = { id: string; resolve: (value: unknown) => void };
type HeldRetire = {
  id: string;
  incarnation: string;
  snapshotEpoch: number;
  generation: number;
  outcome: RetireOutcome;
  resolve: (value: unknown) => void;
  reject: (reason?: unknown) => void;
};
const heldChecks: HeldCheck[] = [];
const heldReleases: HeldRelease[] = [];
const heldQueuePauses: HeldQueuePause[] = [];
let heldRetire: HeldRetire | null = null;
let holdCheckArmed = false;
let nextCheckStatus: string | null = null;
let failReleaseArmed = false;
let holdReleaseArmed = false;
let holdQueuePauseArmed = false;

function cloneRetireRows(rows: Array<Record<string, unknown>>): Array<Record<string, unknown>> {
  return rows.map((row) => ({ ...row }));
}

function buildRetireRows(variant: RetireVariant = retireVariant): Array<Record<string, unknown>> {
  const rows = SELECTED_RETIRE_ROWS.map((row) => ({ ...row }) as Record<string, unknown>);
  if (rows.length === 0) return rows;
  if (variant === "replaced") {
    rows[0].name = RETIRE_REPLACEMENT_NAME;
    rows[0].incarnation = RETIRE_REPLACEMENT_INCARNATION;
  } else if (variant === "missing") {
    delete rows[0].incarnation;
  } else if (variant === "malformed") {
    rows[0].incarnation = RETIRE_MALFORMED_INCARNATION;
    rows[0].speedBps = RETIRE_MALFORMED_SPEED_BPS;
  }
  return rows;
}

function supportedIncarnation(value: unknown): value is string {
  return (
    typeof value === "string" &&
    /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(value)
  );
}

function isRetireOutcome(value: unknown): value is RetireOutcome {
  return value === "ack" || value === "reject" || value === "ambiguous";
}

function retireScenarioActive(): boolean {
  return retireScenarioEnabled || selectedRetireEnabled;
}

function selectedRetireLabel(
  id: string | null,
  incarnation: string | null,
  snapshotEpoch: number | null,
): RetireLabel {
  if (!selectedRetireEnabled) return "unknown";
  if (snapshotEpoch !== retireEpoch) return "stale-epoch";
  if (id === null || id.length === 0) return "unknown";
  if (!SELECTED_RETIRE_IDS.has(id)) return "unknown";
  if (!supportedIncarnation(incarnation)) return "malformed";
  const matching = retireRows.filter((item) => item.id === id);
  if (matching.length !== 1) return "missing";
  const row = matching[0];
  if (!supportedIncarnation(row.incarnation)) return "unsupported";
  if (row.incarnation !== incarnation) return "stale-token";
  return id === CHOSEN_QUEUE_ID ? "chosen" : "other";
}

function retireLabel(
  id: string | null,
  incarnation: string | null,
  snapshotEpoch: number | null,
): RetireLabel {
  if (selectedRetireEnabled) return selectedRetireLabel(id, incarnation, snapshotEpoch);
  if (!retireScenarioEnabled) return "unknown";
  if (snapshotEpoch !== retireEpoch) return "stale-epoch";
  if (id === null || id.length === 0) return "unknown";
  if (id !== CHOSEN_QUEUE_ID) {
    return QUEUE_ROWS.some((row) => row.id === id) ? "other" : "unknown";
  }
  if (!supportedIncarnation(incarnation)) return "malformed";
  const row = retireRows.find((item) => item.id === id);
  if (row === undefined) return "missing";
  if (!supportedIncarnation(row.incarnation)) return "unsupported";
  if (row.incarnation !== incarnation) return "stale-token";
  return "chosen";
}

function retireReply(
  id: string,
  incarnation: string,
  snapshotEpoch: number,
  generation: number,
  outcome: RetireOutcome,
): unknown {
  if (outcome === "reject") {
    // Raw backend detail must be mapped to a fixed safe message by the real
    // controller; it never enters reports or rendered text.
    throw RETIRE_REJECTED_RAW_ERROR;
  }
  if (outcome === "ambiguous") {
    // Invalid/malformed receipt: outcome cannot be confirmed, no mutation.
    return { acknowledged: false, action: "retireRecord", id };
  }
  // A confirmed receipt applies once, only on the still-matching connection
  // epoch and exact captured row identity. A late reply after reconnect does
  // not mutate the replacement connection's rows.
  if (
    retireScenarioActive() &&
    snapshotEpoch === retireEpoch &&
    generation === retireGeneration
  ) {
    const matching = retireRows.filter((row) => row.id === id);
    if (matching.length === 1 && matching[0].incarnation === incarnation) {
      retireRows = retireRows.filter((row) => row.id !== id);
      // The next snapshot invocation, whichever caller issues it (the
      // action's continuation or a concurrent scheduled poll), is the
      // first observed after this ACK; this fixture cannot tell them apart.
      postAckFirstObservedPending = true;
    }
  }
  return { acknowledged: true, action: "retireRecord", id };
}

function record(command: string, label: string): void {
  calls.push({ command, label });
}

function recordUnknown(command: string): void {
  record(command, "unknown");
}

function labelForUrl(url: unknown): Label {
  if (typeof url !== "string") return "unknown";
  if (collisionEnteredUrl !== null && url === collisionEnteredUrl) return "collision";
  return LABEL_BY_URL.get(url) ?? "unknown";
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
  if (label === "collision" && collisionFilename !== null) {
    collisionHandleSeq += 1;
    return {
      status: "collision",
      collision: {
        handle: `visual-collision-handle-${collisionHandleSeq}`,
        filename: collisionFilename,
      },
    };
  }
  return { status: "queued", id: "dl-visual-proof", hashRecorded: true };
}

// Counts/labels only ever leave the page (args are never exposed), so the
// signed sample value and issued admission ids cannot leak into manifests
// or diagnostics. `control` arms the mock for the NEXT real button click;
// it never renders or mutates App state directly.
const control = {
  enableCollisionScenario(config: { enteredUrl?: unknown; filename?: unknown }): void {
    const enteredUrl = config?.enteredUrl;
    const filename = config?.filename;
    collisionEnteredUrl =
      typeof enteredUrl === "string" && enteredUrl.length > 0 ? enteredUrl : null;
    collisionFilename =
      typeof filename === "string" && filename.length > 0 ? filename : null;
  },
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
    if (heldRetire !== null) {
      const held = heldRetire;
      heldRetire = null;
      held.resolve({ acknowledged: false, action: "retireRecord", id: held.id });
    }
  },
  heldCounts(): { checks: number; releases: number; pauses: number; retires: number } {
    return {
      checks: heldChecks.length,
      releases: heldReleases.length,
      pauses: heldQueuePauses.length,
      retires: heldRetire === null ? 0 : 1,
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
  // Retire scenario arming only: serves synthetic snapshot rows with a valid
  // daemon incarnation + supported capability, and lets the capture control
  // missing/malformed legacy rows, same-ID replacement, and the next bounded
  // retire reply. It never touches the DOM or mutates App state directly.
  enableRetireScenario(): void {
    retireGeneration += 1;
    retireScenarioEnabled = true;
    selectedRetireEnabled = false;
    selectedRetireOutcomes = [];
    retireVariant = "supported";
    retireRows = buildRetireRows(retireVariant);
    retireEpoch = RETIRE_BASE_EPOCH;
    holdRetireArmed = false;
    nextRetireOutcome = "ack";
    postAckFirstObservedPending = false;
  },
  enableSelectedRetireScenario(): void {
    retireGeneration += 1;
    retireScenarioEnabled = false;
    selectedRetireEnabled = true;
    selectedRetireOutcomes = [];
    retireVariant = "supported";
    retireRows = buildRetireRows(retireVariant);
    retireEpoch = RETIRE_BASE_EPOCH;
    holdRetireArmed = false;
    nextRetireOutcome = "ack";
    postAckFirstObservedPending = false;
  },
  replaceChosenRetireRow(): void {
    retireVariant = "replaced";
    retireRows = buildRetireRows(retireVariant);
  },
  setChosenRetireIdentity(mode: "missing" | "malformed"): void {
    retireVariant = mode;
    retireRows = buildRetireRows(retireVariant);
  },
  resetRetireRows(): void {
    retireVariant = "supported";
    retireRows = buildRetireRows(retireVariant);
  },
  setNextRetireOutcome(outcome: RetireOutcome): void {
    nextRetireOutcome = outcome;
  },
  setSelectedRetireOutcomes(outcomes: readonly RetireOutcome[]): void {
    selectedRetireOutcomes = [];
    if (!Array.isArray(outcomes)) return;
    for (const outcome of outcomes.slice(0, MAX_SELECTED_RETIRE_OUTCOMES)) {
      selectedRetireOutcomes.push(isRetireOutcome(outcome) ? outcome : "ack");
    }
  },
  holdNextRetire(): void {
    holdRetireArmed = true;
  },
  releaseHeldRetire(outcome?: RetireOutcome): void {
    const held = heldRetire;
    heldRetire = null;
    if (held === null) return;
    const effectiveOutcome = outcome ?? held.outcome;
    if (effectiveOutcome === "reject") {
      held.reject(RETIRE_REJECTED_RAW_ERROR);
      return;
    }
    held.resolve(
      retireReply(
        held.id,
        held.incarnation,
        held.snapshotEpoch,
        held.generation,
        effectiveOutcome,
      ),
    );
  },
};

const proof = { calls, admission, control };
(window as unknown as { __VISUAL_PROOF__: typeof proof }).__VISUAL_PROOF__ = proof;

export async function invoke(command: string, args?: Record<string, unknown>): Promise<unknown> {
  switch (command) {
    case "start_managed_surge":
    case "connect_surge":
      recordUnknown(command);
      if (retireScenarioActive()) {
        retireEpoch += 1;
        return cloneRetireRows(retireRows);
      }
      return [];
    case "disconnect_surge":
      recordUnknown(command);
      if (retireScenarioActive()) retireEpoch += 1;
      return { ok: true };
    case "list_downloads_snapshot": {
      const label = postAckFirstObservedPending ? "post-ack-first-observed" : "unknown";
      if (postAckFirstObservedPending) postAckFirstObservedPending = false;
      record(command, label);
      if (retireScenarioActive()) {
        return {
          epoch: retireEpoch,
          streamSeq: 0,
          items: cloneRetireRows(retireRows),
        };
      }
      if (queueScenarioEnabled) {
        return {
          epoch: QUEUE_EPOCH,
          streamSeq: 0,
          items: QUEUE_ROWS.map((row) => ({ ...row })),
        };
      }
      return { epoch: 1, streamSeq: 0, items: [] };
    }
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
        if (label === "collision") collisionIds.add(id);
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
      const matched =
        id !== null && (ambiguousIds.has(id) || collisionIds.has(id));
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
      if (id !== null) {
        ambiguousIds.delete(id);
        collisionIds.delete(id);
      }
      return undefined;
    }
    case "resolve_download_collision": {
      const action = stringArg(args, "action");
      const label =
        action === "replace" || action === "download_anyway" || action === "cancel"
          ? action
          : "unknown";
      record(command, label);
      if (label === "unknown") throw "synthetic collision decision unmatched";
      if (label === "cancel") return { status: "cancelled" };
      return { status: "queued", hashRecorded: args?.hash === true };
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
    case "retire_from_queue_snapshot": {
      const generation = retireGeneration;
      const id = stringArg(args, "id");
      const incarnation = stringArg(args, "incarnation");
      const snapshotEpoch =
        typeof args?.snapshotEpoch === "number" ? args.snapshotEpoch : null;
      const label = retireLabel(id, incarnation, snapshotEpoch);
      record(command, label);
      const targetLabel =
        label === "chosen" || (selectedRetireEnabled && label === "other");
      if (!targetLabel) {
        // Never mutate or retarget for a stale/unsupported/other-row call.
        if (label === "stale-epoch") throw "Superseded";
        if (label === "unsupported") throw "RetireLegacy";
        if (label === "malformed") throw "RetireMalformed";
        throw "RetireStale";
      }
      if (holdRetireArmed) {
        holdRetireArmed = false;
        if (heldRetire !== null) throw "RetireStale";
        const outcome = selectedRetireEnabled
          ? (selectedRetireOutcomes.shift() ?? "ack")
          : nextRetireOutcome;
        if (!selectedRetireEnabled) nextRetireOutcome = "ack";
        const heldId = id ?? "";
        const heldIncarnation = incarnation ?? "";
        const heldEpoch = snapshotEpoch ?? -1;
        return new Promise<unknown>((resolve, reject) => {
          heldRetire = {
            id: heldId,
            incarnation: heldIncarnation,
            snapshotEpoch: heldEpoch,
            generation,
            outcome,
            resolve,
            reject,
          };
        });
      }
      const outcome = selectedRetireEnabled
        ? (selectedRetireOutcomes.shift() ?? "ack")
        : nextRetireOutcome;
      if (!selectedRetireEnabled) nextRetireOutcome = "ack";
      return retireReply(
        id ?? "",
        incarnation ?? "",
        snapshotEpoch ?? -1,
        generation,
        outcome,
      );
    }
    default:
      record(`unexpected:${command}`, "unknown");
      throw "unexpectedCommand";
  }
}
