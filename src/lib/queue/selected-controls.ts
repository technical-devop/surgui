import type { DownloadStatus } from "./types.ts";

/**
 * Focused orchestration for selected queue controls.
 *
 * Scope (verified against the pinned Rust commands and Surge v0.13.1):
 * - `pause` maps to `control_download("pause", id)` -> Surge `POST /pause`.
 * - `removeRecord` maps to `control_download("removeRecord", id)` -> Surge
 *   `POST /delete`. Surge's `/delete` removes the queue record and, for an
 *   unfinished download, asynchronously removes its partial `.surge` file.
 * - There is no separate stop action: Surge `/cancel` calls the same
 *   `LocalDownloadService.Pause` implementation as `/pause`. No stop API is
 *   invented here.
 * - Delete-files is deliberately unsupported. Surge `/purge` looks up the
 *   stored destination and removes whichever file currently occupies it, so it
 *   is never exposed without an ownership-verified capability.
 *
 * Safety boundaries:
 * - Frozen ids are snapshot keys, NOT stable record identity. A daemon may
 *   reuse/replace an id between the item snapshot and command execution.
 *   `keep` only filters on the snapshot status; it cannot promise that a
 *   completed file is kept if the id now refers to a different record.
 * - A frontend epoch/client check is only an advisory early-stop hint. It is
 *   checked before a microtask dispatch while the backend may capture the
 *   current client at command execution, so it cannot atomically fence a
 *   reconnect. Dispatch therefore requires a backend-issued, connection-bound
 *   token (`SelectedControlBackendBinding`) that atomically binds the backend
 *   command to the frozen epoch/client. Missing or mismatched bindings reject
 *   the whole operation before any control/reconcile call. This module only
 *   validates binding shape/identity; actual backend enforcement is not
 *   verified here and must be validated by a future adapter.
 * - `NativeQueueController` cannot be used directly as a port: its `control`
 *   silently returns/catches errors instead of proving server acknowledgment,
 *   its refresh can join an existing read instead of starting a fresh one, it
 *   has no atomic backend epoch/client binding, and it has no trusted typed
 *   rejection discriminant or backend-enforced recovery/fencing capability.
 *   UI/controller wiring must wait until those backend capabilities exist;
 *   this module stays unwired rather than fabricating a port.
 * - A caller must hold a shared queue-mutation operation lock through an
 *   explicit `SelectedControlOperationGuard`; this module acquires it before
 *   dispatch. The summary is bounded by the dispatch, reconcile, and total
 *   deadlines, but the guard is NOT released merely because the summary
 *   returned: it remains held while any original underlying control or
 *   reconcile Promise can still settle or cause side effects. A fresh
 *   reconciliation read never releases a still-pending late mutation.
 * - Once every tracked Promise has settled, the guard is released only when
 *   control settlement is semantically safe (an exact acknowledgment, or a
 *   trusted typed rejection that proves the request was not sent or was
 *   rejected before applying). Any ambiguous, timeout, superseded, or invalid
 *   control settlement poisons the guard fail closed. A non-empty
 *   `recoveryToken`/`fencingToken` raw string is NOT a backend fence and never
 *   authorizes release; this module has no concrete validated
 *   backend-enforced recovery capability. Poisoned guards stay held fail
 *   closed and require an app/service restart or explicit safe recovery
 *   outside this module. Promise settlement alone does not prove the daemon
 *   stopped a timed-out transport operation. Reconcile is read-only, so its
 *   underlying Promise settlement removes only the pending-read hold.
 * - Ids are bounded, deduped, dispatched sequentially with bounded per-item,
 *   reconciliation, and total deadlines, never retried, and every item settles
 *   as acknowledged/failed/unconfirmed (or unattempted after an early stop).
 *   The total deadline is checked against a monotonic clock before each
 *   dispatch and before reconciliation, and rechecked immediately before
 *   invoking `port.control`/`port.reconcile` inside the scheduled microtask so
 *   a deadline expiring during advisory `isCurrent` or while the microtask is
 *   queued prevents the call (leaving the item unattempted without poisoning
 *   when no side effect was possible), in addition to pending promise timers.
 *   A synchronous adapter call that blocks the event loop cannot be preempted
 *   by these timers or clock checks; adapters must yield promptly.
 *   Acknowledged requires an explicit server acknowledgment for the exact
 *   action/id. Reconcile requires an explicit fresh-read result; joining or
 *   failing a read is never labeled fresh. After abort/timeout/deadline, the
 *   affected item stays unconfirmed even if reconciliation returns early, and
 *   callers are told to refresh later.
 * - When anything was dispatched and the binding is still current, the port
 *   performs a fresh reconciliation read before the summary is returned. If the
 *   binding changed, the summary is marked `stale` and the caller must not
 *   project it onto the replacement connection.
 * - Port rejections are classified only from a trusted typed
 *   `SelectedControlPortFailure`. Arbitrary strings, Error instances, and
 *   structurally similar plain objects are ambiguous by default; text
 *   substrings never prove "not sent" or "rejected". Each control settlement
 *   (including its acknowledgment and failure stage) is read once into an
 *   immutable validated record shared by guard safety and reporting; unknown
 *   stages and throwing getters are ambiguous and poison the guard.
 */

export type SelectedControlAction = "pause" | "removeRecord";

export type SelectedControlItemStatus =
  | "acknowledged"
  | "failed"
  | "unconfirmed"
  | "unattempted";

export type SelectedControlSummaryStatus =
  | "done"
  | "partial"
  | "failed"
  | "unconfirmed"
  | "rejected"
  | "stopped";

export interface SelectedControlConnection {
  /** Exact connection epoch captured before dispatching anything. */
  readonly epoch: number;
  /** Opaque client identity; the port compares it by identity. */
  readonly client: unknown;
}

/**
 * Backend-issued proof that command execution is atomically bound to the exact
 * frozen epoch/client. Frontend adapters must not synthesize this from their own
 * epoch/client checks; return null/undefined from `bind` until the backend can
 * enforce the binding at command execution. This module validates only shape,
 * connection identity, and token bounds; it cannot verify that the backend
 * actually enforces the binding. Backend enforcement is not verified here.
 */
export interface SelectedControlBackendBinding {
  readonly epoch: number;
  readonly client: unknown;
  /** Opaque non-empty backend-issued binding token/fence. */
  readonly token: string;
}

/** Explicit server acknowledgment for one exact action/id. */
export interface SelectedControlAcknowledgement {
  readonly acknowledged: true;
  readonly action: SelectedControlAction;
  readonly id: string;
}

/** Must be `{ fresh: true }` only when a new read started after dispatch. */
export interface SelectedControlReconcileOutcome {
  readonly fresh: boolean;
}

export interface SelectedControlItemSnapshot {
  readonly id: string;
  readonly status: DownloadStatus;
}

/**
 * A guarded acquisition returned by the shared operation lock. Any token-like
 * fields a caller/implementer adds are ignored as recovery proof: only
 * concrete backend-enforced recovery, which this module does not have, could
 * authorize release after a poisoned control settlement.
 */
export interface SelectedControlGuardLease {
  release(): void;
}

export type SelectedControlAcquiredGuard =
  | (() => void)
  | SelectedControlGuardLease;

/**
 * Shared external lock contract for queue mutations. `acquire` must reject
 * (throw) when another operation holds the lock and return either a release
 * callback or a lease with a release method. Release is called at most once,
 * only after the operation flow is done and every tracked underlying Promise
 * has settled under safe settlement semantics. Any ambiguous, timeout,
 * superseded, or invalid control settlement poisons the acquisition fail
 * closed; no lease token bypass exists and this module has no validated
 * backend-enforced recovery path.
 */
export interface SelectedControlOperationGuard {
  acquire(connection: SelectedControlConnection): SelectedControlAcquiredGuard;
}

export type SelectedControlFailureStage =
  | "notConnected"
  | "rejected"
  | "superseded"
  | "timeout"
  | "ambiguous";

const SELECTED_CONTROL_PORT_FAILURE_BRAND = Symbol(
  "selectedControlPortFailure",
);

/**
 * Trusted structured port rejection for a future adapter. Arbitrary strings,
 * Error objects, and plain objects (even ones with code/message/stage fields)
 * are deliberately ambiguous. An adapter may construct this only when the
 * backend supplies provable stage information; default classification is
 * always ambiguous.
 */
export class SelectedControlPortFailure extends Error {
  readonly stage: SelectedControlFailureStage;
  readonly [SELECTED_CONTROL_PORT_FAILURE_BRAND]: true;

  constructor(
    stage: SelectedControlFailureStage,
    message = "Selected control port failure",
  ) {
    super(message);
    this.name = "SelectedControlPortFailure";
    this.stage = stage;
    this[SELECTED_CONTROL_PORT_FAILURE_BRAND] = true;
  }
}

export function selectedControlPortFailure(
  stage: SelectedControlFailureStage,
  message?: string,
): SelectedControlPortFailure {
  return new SelectedControlPortFailure(stage, message);
}

function isTrustedPortFailure(err: unknown): err is SelectedControlPortFailure {
  try {
    return (
      err instanceof SelectedControlPortFailure &&
      (err as SelectedControlPortFailure)[SELECTED_CONTROL_PORT_FAILURE_BRAND] ===
        true
    );
  } catch {
    return false;
  }
}

/**
 * Adapter boundary for a later controller/UI integration. The same frozen
 * `connection` object is passed to every call for the whole operation.
 */
export interface SelectedControlPort {
  /**
   * REQUIRED backend capability. Return a backend-issued binding matching the
   * frozen connection, or null/undefined when atomic binding is unsupported.
   */
  bind(
    connection: SelectedControlConnection,
  ): SelectedControlBackendBinding | null | undefined;
  /** Advisory early-stop hint only; never an atomic reconnect fence. */
  isCurrent?(connection: SelectedControlConnection): boolean;
  /**
   * Dispatch using the backend binding. Must resolve only with an explicit
   * server acknowledgment for the exact action/id; resolving `undefined` or a
   * fabricated result is treated as unconfirmed, never acknowledged. Rejections
   * are classified only when they are trusted `SelectedControlPortFailure`
   * instances; every other rejection is ambiguous and never retried. Adapter
   * work must yield promptly: a synchronously blocking call cannot be
   * preempted by the operation's timers or monotonic deadline checks.
   */
  control(
    binding: SelectedControlBackendBinding,
    action: SelectedControlAction,
    id: string,
  ): Promise<SelectedControlAcknowledgement>;
  /**
   * Start a new backend read after dispatch and report whether it was truly
   * fresh. A read that joined an existing refresh must return `{ fresh: false }`.
   */
  reconcile(
    binding: SelectedControlBackendBinding,
  ): Promise<SelectedControlReconcileOutcome>;
}

/**
 * What the caller intends for files on the disk.
 *
 * - `keep`: only entries observed as completed in the snapshot may be sent to
 *   `/delete`. Any unfinished snapshot entry rejects before any IPC because
 *   `/delete` can asynchronously remove partial `.surge` files. Frozen ids are
 *   not stable record identity; keep does not promise file preservation if an
 *   id was replaced by a different record before dispatch.
 * - `recordOnly`: uses the record-removal route only; unfinished entries are
 *   allowed only when `acknowledgePartialCleanup` explicitly consents to the
 *   disclosed asynchronous partial-file cleanup.
 * - `delete`: always rejected. No ownership-verified delete-files capability
 *   exists, and `/purge` is never called.
 *
 * The UI's `ask` preference is resolved before calling this module into
 * `keep` or `recordOnly` (with explicit consent when unfinished work is
 * included). Preference persistence is intentionally outside this module.
 */
export type SelectedRemovalIntent = "keep" | "recordOnly" | "delete";

export interface SelectedRemovalOptions {
  readonly intent: SelectedRemovalIntent;
  readonly acknowledgePartialCleanup?: boolean;
}

export interface SelectedControlRequest {
  readonly action: SelectedControlAction;
  /** Frozen selection snapshot. Cloned and deduped before the first await. */
  readonly selectedIds: readonly string[];
  /**
   * Queue snapshot used only for eligibility/consent preflight. A selected id
   * missing from this snapshot is treated as `unknown` (unfinished), so
   * hiding it through a filter never drops it from the frozen selection.
   */
  readonly items: readonly SelectedControlItemSnapshot[];
  readonly connection: SelectedControlConnection;
  readonly port: SelectedControlPort;
  /** Shared exclusive queue-mutation lock; required before any dispatch. */
  readonly guard: SelectedControlOperationGuard;
  readonly removal?: SelectedRemovalOptions;
  /** Optional lower bound; clamped to MAX_SELECTED_CONTROL_ITEMS. */
  readonly maxItems?: number;
  /** Bounded dispatch deadline in milliseconds. */
  readonly controlTimeoutMs?: number;
  /** Bounded reconciliation deadline in milliseconds. */
  readonly reconcileTimeoutMs?: number;
  /**
   * Bounded total elapsed deadline for dispatch plus reconciliation. The
   * summary returns by this deadline even when underlying work remains pending.
   * The deadline is also checked against a monotonic clock before each
   * dispatch and before reconciliation, and rechecked inside the scheduled
   * microtask immediately before calling `port.control`/`port.reconcile`. A
   * synchronously blocking adapter call cannot be preempted by this check or
   * by timers.
   */
  readonly totalTimeoutMs?: number;
  /** Optional alias for `totalTimeoutMs`. */
  readonly operationTimeoutMs?: number;
  /**
   * Optional deterministic monotonic clock in milliseconds for total-deadline
   * checks. Defaults to the platform `performance.now()` monotonic source.
   * There is no `Date.now()` fallback: wall time is not monotonic. When no
   * injected source is provided and the platform source is absent or unusable,
   * the operation fails closed before dispatch. Must return finite monotonic
   * values; an adapter that blocks synchronously still cannot be preempted.
   */
  readonly monotonicNow?: () => number;
  readonly signal?: AbortSignal;
}

export type SelectedControlStopReason =
  | "invalidAction"
  | "invalidSelection"
  | "invalidConnection"
  | "invalidRemovalOptions"
  | "tooManySelected"
  | "deleteFilesUnsupported"
  | "unfinishedKeepRejected"
  | "partialCleanupConsentRequired"
  | "noEligibleItems"
  | "backendBindingUnsupported"
  | "operationLockRequired"
  | "operationLockUnavailable"
  | "connectionChanged"
  | "disconnected"
  | "unconfirmed"
  | "timeout"
  | "aborted";

export type SelectedControlReconcileStatus = "done" | "failed" | "skipped";

export interface SelectedControlItemResult {
  readonly id: string;
  readonly action: SelectedControlAction;
  readonly status: SelectedControlItemStatus;
  readonly code: string;
  readonly message: string;
}

export interface SelectedControlSummary {
  readonly action: SelectedControlAction;
  readonly status: SelectedControlSummaryStatus;
  readonly total: number;
  readonly acknowledged: number;
  readonly failed: number;
  readonly unconfirmed: number;
  readonly unattempted: number;
  readonly results: SelectedControlItemResult[];
  readonly stopReason: SelectedControlStopReason | null;
  /** True when the bound epoch/client was no longer current. */
  readonly stale: boolean;
  readonly dispatched: boolean;
  readonly reconciled: SelectedControlReconcileStatus;
  readonly connectionEpoch: number;
  readonly message: string;
}

export const MAX_SELECTED_CONTROL_ITEMS = 1000;
export const MAX_SELECTED_CONTROL_ID_LENGTH = 1024;
export const MAX_SELECTED_CONTROL_BINDING_TOKEN_LENGTH = 1024;
export const DEFAULT_CONTROL_TIMEOUT_MS = 10_000;
export const MAX_CONTROL_TIMEOUT_MS = 30_000;
export const DEFAULT_RECONCILE_TIMEOUT_MS = 10_000;
export const MAX_RECONCILE_TIMEOUT_MS = 30_000;
export const DEFAULT_TOTAL_TIMEOUT_MS = 30_000;
export const MAX_TOTAL_TIMEOUT_MS = 120_000;

const MESSAGE_PAUSE_ACK = "Pause acknowledged. The daemon applies state changes asynchronously.";
const MESSAGE_PAUSE_INELIGIBLE = "This download is not eligible for pause.";
const MESSAGE_REMOVE_ACK_COMPLETED =
  "Record removal acknowledged for the id observed as completed at snapshot time. The completed file is not removed by this action only while the id still refers to the same record; frozen ids are not stable record identity, so a replacement record at this id is not protected.";
const MESSAGE_REMOVE_ACK_UNFINISHED =
  "Record removal acknowledged. The daemon may also asynchronously remove this unfinished download's partial .surge file. Frozen ids are not stable record identity, so this acknowledgment applies to the record matching this id at execution time.";
const MESSAGE_FAILED_REJECTED = "The daemon rejected this action.";
const MESSAGE_FAILED_NOT_CONNECTED = "Not connected. No action was sent for this item.";
const MESSAGE_UNCONFIRMED_AMBIGUOUS =
  "Outcome could not be confirmed. It may still have applied and was not retried automatically. Refresh the queue later to reconcile.";
const MESSAGE_UNCONFIRMED_CONNECTION =
  "The connection changed before the outcome could be confirmed. It was not retried automatically. Refresh the queue later to reconcile.";
const MESSAGE_UNCONFIRMED_TIMEOUT =
  "The action timed out before an explicit server acknowledgment arrived. The outcome is unconfirmed, it was not retried automatically, and the queue should be refreshed later.";
const MESSAGE_UNCONFIRMED_NO_ACK =
  "The daemon did not return an explicit acknowledgment for this action. The outcome is unconfirmed, it was not retried automatically, and the queue should be refreshed later.";
const MESSAGE_UNATTEMPTED_STOPPED = "Not attempted because the operation stopped.";
const MESSAGE_UNATTEMPTED_BLOCKED = "Not attempted because the operation was rejected before dispatch.";
const MESSAGE_REMOVE_CONSENT_REQUIRED =
  "Removal was not started. Selected unfinished downloads may lose partial .surge files asynchronously through /delete; confirm partial cleanup explicitly or choose another action.";
const MESSAGE_REMOVE_KEEP_UNFINISHED =
  "Record removal was not started because the selection contains unfinished downloads. Keeping files is only eligible for entries observed as completed at snapshot time; /delete can asynchronously remove partial .surge files, and frozen ids are not stable record identity.";
const MESSAGE_DELETE_FILES_UNSUPPORTED =
  "Deleting downloaded files is not supported. No daemon action was sent.";
const MESSAGE_INVALID_ACTION = "Unsupported selected control action. No daemon action was sent.";
const MESSAGE_INVALID_SELECTION = "The selection is invalid. No daemon action was sent.";
const MESSAGE_TOO_MANY = "Too many downloads were selected. No daemon action was sent.";
const MESSAGE_INVALID_CONNECTION =
  "The connection binding is invalid. No daemon action was sent.";
const MESSAGE_INVALID_REMOVAL =
  "Removal options are invalid. No daemon action was sent.";
const MESSAGE_NO_ELIGIBLE = "No selected downloads were eligible for this action.";
const MESSAGE_BACKEND_BINDING_UNSUPPORTED =
  "Selected controls are unsupported because atomic backend epoch/client binding is not available or does not match the frozen connection. No daemon action was sent. Do not wire NativeQueueController directly as a port.";
const MESSAGE_OPERATION_LOCK_REQUIRED =
  "A shared queue-mutation operation lock is required. No daemon action was sent.";
const MESSAGE_OPERATION_LOCK_UNAVAILABLE =
  "The shared queue-mutation operation lock is unavailable. No daemon action was sent.";
const MESSAGE_STOPPED_CONNECTION =
  "The connection changed. The remaining selection was not attempted.";
const MESSAGE_STOPPED_DISCONNECTED =
  "The connection was lost. The remaining selection was not attempted.";
const MESSAGE_STOPPED_UNCONFIRMED =
  "An item outcome could not be confirmed. The remaining selection was not attempted.";
const MESSAGE_STOPPED_ABORTED =
  "The operation was cancelled. The remaining selection was not attempted.";
const MESSAGE_STOPPED_TIMEOUT =
  "The operation deadline expired. The remaining selection was not attempted.";

type TrackedSettlement<T = unknown> =
  | { readonly kind: "fulfilled"; readonly value: T }
  | { readonly kind: "rejected"; readonly error: unknown };

type ControlSettlementRecord =
  | { readonly kind: "acknowledged"; readonly safe: true }
  | {
      readonly kind: "failed";
      readonly code: "notConnected" | "rejected";
      readonly message: string;
      readonly stopReason: SelectedControlStopReason | null;
      readonly safe: true;
    }
  | {
      readonly kind: "unconfirmed";
      readonly code:
        | "missingAcknowledgement"
        | "connectionChanged"
        | "timeout"
        | "ambiguous";
      readonly message: string;
      readonly stopReason: SelectedControlStopReason;
      readonly stale: boolean;
      readonly safe: false;
    };

const ACKNOWLEDGED_SETTLEMENT: ControlSettlementRecord = Object.freeze({
  kind: "acknowledged",
  safe: true,
});

const FAILED_NOT_CONNECTED_SETTLEMENT: ControlSettlementRecord = Object.freeze({
  kind: "failed",
  code: "notConnected",
  message: MESSAGE_FAILED_NOT_CONNECTED,
  stopReason: "disconnected",
  safe: true,
});

const FAILED_REJECTED_SETTLEMENT: ControlSettlementRecord = Object.freeze({
  kind: "failed",
  code: "rejected",
  message: MESSAGE_FAILED_REJECTED,
  stopReason: "unconfirmed",
  safe: true,
});

const UNCONFIRMED_MISSING_ACK_SETTLEMENT: ControlSettlementRecord = Object.freeze({
  kind: "unconfirmed",
  code: "missingAcknowledgement",
  message: MESSAGE_UNCONFIRMED_NO_ACK,
  stopReason: "unconfirmed",
  stale: false,
  safe: false,
});

const UNCONFIRMED_SUPERSEDED_SETTLEMENT: ControlSettlementRecord = Object.freeze({
  kind: "unconfirmed",
  code: "connectionChanged",
  message: MESSAGE_UNCONFIRMED_CONNECTION,
  stopReason: "connectionChanged",
  stale: true,
  safe: false,
});

const UNCONFIRMED_TIMEOUT_SETTLEMENT: ControlSettlementRecord = Object.freeze({
  kind: "unconfirmed",
  code: "timeout",
  message: MESSAGE_UNCONFIRMED_TIMEOUT,
  stopReason: "timeout",
  stale: false,
  safe: false,
});

const UNCONFIRMED_AMBIGUOUS_SETTLEMENT: ControlSettlementRecord = Object.freeze({
  kind: "unconfirmed",
  code: "ambiguous",
  message: MESSAGE_UNCONFIRMED_AMBIGUOUS,
  stopReason: "unconfirmed",
  stale: false,
  safe: false,
});

function parseControlSettlement(
  settlement: TrackedSettlement,
  action: SelectedControlAction,
  id: string,
): ControlSettlementRecord {
  try {
    if (settlement.kind === "fulfilled") {
      return isValidAcknowledgement(settlement.value, action, id)
        ? ACKNOWLEDGED_SETTLEMENT
        : UNCONFIRMED_MISSING_ACK_SETTLEMENT;
    }
    const err = settlement.error;
    if (!isTrustedPortFailure(err)) {
      return UNCONFIRMED_AMBIGUOUS_SETTLEMENT;
    }
    let stage: unknown;
    try {
      stage = err.stage;
    } catch {
      return UNCONFIRMED_AMBIGUOUS_SETTLEMENT;
    }
    if (stage === "notConnected") return FAILED_NOT_CONNECTED_SETTLEMENT;
    if (stage === "rejected") return FAILED_REJECTED_SETTLEMENT;
    if (stage === "superseded") return UNCONFIRMED_SUPERSEDED_SETTLEMENT;
    if (stage === "timeout") return UNCONFIRMED_TIMEOUT_SETTLEMENT;
    return UNCONFIRMED_AMBIGUOUS_SETTLEMENT;
  } catch {
    return UNCONFIRMED_AMBIGUOUS_SETTLEMENT;
  }
}

function itemResult(
  id: string,
  action: SelectedControlAction,
  status: SelectedControlItemStatus,
  code: string,
  message: string,
): SelectedControlItemResult {
  return { id, action, status, code, message };
}

function settleCounts(results: readonly SelectedControlItemResult[]): {
  total: number;
  acknowledged: number;
  failed: number;
  unconfirmed: number;
  unattempted: number;
} {
  let acknowledged = 0;
  let failed = 0;
  let unconfirmed = 0;
  let unattempted = 0;
  for (const result of results) {
    if (result.status === "acknowledged") acknowledged += 1;
    else if (result.status === "failed") failed += 1;
    else if (result.status === "unconfirmed") unconfirmed += 1;
    else unattempted += 1;
  }
  return {
    total: results.length,
    acknowledged,
    failed,
    unconfirmed,
    unattempted,
  };
}

function summaryFor(
  action: SelectedControlAction,
  results: SelectedControlItemResult[],
  connectionEpoch: number,
  options: {
    stopReason: SelectedControlStopReason | null;
    stale: boolean;
    dispatched: boolean;
    reconciled: SelectedControlReconcileStatus;
    message: string;
  },
): SelectedControlSummary {
  const counts = settleCounts(results);
  return {
    action,
    status: "failed",
    ...counts,
    results,
    stopReason: options.stopReason,
    stale: options.stale,
    dispatched: options.dispatched,
    reconciled: options.reconciled,
    connectionEpoch,
    message: options.message,
  };
}

function computeSummaryStatus(
  counts: ReturnType<typeof settleCounts>,
  stale: boolean,
): SelectedControlSummaryStatus {
  if (counts.unconfirmed > 0) return "unconfirmed";
  if (
    counts.acknowledged === counts.total &&
    counts.failed === 0 &&
    counts.unattempted === 0
  ) {
    return stale ? "partial" : "done";
  }
  if (stale) return counts.acknowledged > 0 ? "partial" : "stopped";
  if (counts.acknowledged > 0) return "partial";
  if (counts.unattempted > 0 && counts.failed === 0) return "stopped";
  return "failed";
}

function normalizeIds(
  raw: readonly string[],
  maxItems: number,
):
  | { ok: true; ids: string[] }
  | { ok: false; reason: "invalidSelection" | "tooManySelected"; ids: string[] } {
  if (!Array.isArray(raw)) {
    return { ok: false, reason: "invalidSelection", ids: [] };
  }
  const ids: string[] = [];
  const seen = new Set<string>();
  for (const id of raw) {
    if (
      typeof id !== "string" ||
      id.length === 0 ||
      id.length > MAX_SELECTED_CONTROL_ID_LENGTH
    ) {
      return { ok: false, reason: "invalidSelection", ids: [] };
    }
    if (seen.has(id)) continue;
    seen.add(id);
    ids.push(id);
    if (ids.length > maxItems) {
      return { ok: false, reason: "tooManySelected", ids: [] };
    }
  }
  if (ids.length === 0) {
    return { ok: false, reason: "invalidSelection", ids: [] };
  }
  return { ok: true, ids };
}

function normalizeTimeout(value: unknown, fallback: number, max: number): number {
  if (typeof value !== "number" || !Number.isFinite(value) || value <= 0) {
    return fallback;
  }
  return Math.min(Math.max(Math.floor(value), 1), max);
}

function isValidConnection(value: unknown): value is SelectedControlConnection {
  if (value === null || typeof value !== "object") return false;
  const candidate = value as Record<string, unknown>;
  if (
    typeof candidate.epoch !== "number" ||
    !Number.isSafeInteger(candidate.epoch) ||
    candidate.epoch < 0
  ) {
    return false;
  }
  return candidate.client !== null && candidate.client !== undefined;
}

function freezeConnection(connection: SelectedControlConnection): SelectedControlConnection {
  return Object.freeze({ epoch: connection.epoch, client: connection.client });
}

function isValidBackendBinding(
  value: unknown,
  connection: SelectedControlConnection,
): value is SelectedControlBackendBinding {
  if (value === null || typeof value !== "object") return false;
  const candidate = value as Record<string, unknown>;
  return (
    candidate.epoch === connection.epoch &&
    candidate.client === connection.client &&
    typeof candidate.token === "string" &&
    candidate.token.length > 0 &&
    candidate.token.length <= MAX_SELECTED_CONTROL_BINDING_TOKEN_LENGTH
  );
}

function isValidAcknowledgement(
  value: unknown,
  action: SelectedControlAction,
  id: string,
): value is SelectedControlAcknowledgement {
  try {
    if (value === null || typeof value !== "object") return false;
    const candidate = value as Record<string, unknown>;
    return (
      candidate.acknowledged === true &&
      candidate.action === action &&
      candidate.id === id
    );
  } catch {
    return false;
  }
}

function isFreshReconcileOutcome(value: unknown): boolean {
  try {
    if (value === null || typeof value !== "object") return false;
    return (value as Record<string, unknown>).fresh === true;
  } catch {
    return false;
  }
}

function isValidAction(value: unknown): value is SelectedControlAction {
  return value === "pause" || value === "removeRecord";
}

function isPauseEligible(status: string): boolean {
  return status !== "paused" && status !== "completed" && status !== "failed";
}

function resultMessageForAcknowledged(
  action: SelectedControlAction,
  status: string,
): string {
  if (action === "pause") return MESSAGE_PAUSE_ACK;
  if (status === "completed") return MESSAGE_REMOVE_ACK_COMPLETED;
  return MESSAGE_REMOVE_ACK_UNFINISHED;
}

function finalMessageFor(
  action: SelectedControlAction,
  status: SelectedControlSummaryStatus,
  counts: ReturnType<typeof settleCounts>,
  stopReason: SelectedControlStopReason | null,
  stale: boolean,
  reconciled: SelectedControlReconcileStatus,
  unfinishedRemovalAcknowledged: boolean,
): string {
  const label = action === "pause" ? "Pause" : "Remove record";
  const failedReconcileWarning =
    reconciled === "failed"
      ? " A fresh follow-up read was not confirmed; refresh the queue later."
      : "";
  if (stale) {
    return `${MESSAGE_STOPPED_CONNECTION}${
      counts.acknowledged > 0
        ? ` ${counts.acknowledged} acknowledged item${counts.acknowledged === 1 ? "" : "s"} belong to the previous binding and are not projected onto the replacement connection.`
        : ""
    }`;
  }
  if (status === "done") {
    const suffix =
      reconciled === "done"
        ? " The queue was reconciled with a fresh read."
        : reconciled === "failed"
          ? " A fresh follow-up read was not confirmed; refresh the queue later."
          : "";
    const disclosure =
      action === "removeRecord" && unfinishedRemovalAcknowledged
        ? " The daemon may asynchronously remove partial .surge files for unfinished entries."
        : "";
    return `${label} acknowledged for ${counts.acknowledged} download${counts.acknowledged === 1 ? "" : "s"}.${disclosure}${suffix}`;
  }
  if (status === "unconfirmed") {
    return `${label} outcome could not be confirmed for ${counts.unconfirmed} download${counts.unconfirmed === 1 ? "" : "s"}. It was not retried automatically; refresh the queue later to reconcile.${failedReconcileWarning}`;
  }
  if (status === "stopped") {
    let base = MESSAGE_STOPPED_UNCONFIRMED;
    if (stale) base = MESSAGE_STOPPED_CONNECTION;
    else if (stopReason === "disconnected") base = MESSAGE_STOPPED_DISCONNECTED;
    else if (stopReason === "aborted") base = MESSAGE_STOPPED_ABORTED;
    else if (stopReason === "timeout") base = MESSAGE_STOPPED_TIMEOUT;
    return `${base}${failedReconcileWarning}`;
  }
  if (status === "partial") {
    return `${label} finished partially: ${counts.acknowledged} acknowledged, ${counts.failed} failed, ${counts.unattempted} unattempted. Nothing was retried automatically.${failedReconcileWarning}`;
  }
  return `${label} failed: ${counts.failed} failed, ${counts.unattempted} unattempted. Nothing was retried automatically.${failedReconcileWarning}`;
}

function rejectedPreflight(
  action: SelectedControlAction,
  ids: readonly string[],
  statusById: ReadonlyMap<string, string>,
  stopReason: SelectedControlStopReason,
  resultCode: string,
  message: string,
  options?: {
    unfinishedOnly?: boolean;
    connectionEpoch?: number;
  },
): SelectedControlSummary {
  const actionSafe: SelectedControlAction = action;
  const results = ids.map((id) => {
    const status = statusById.get(id) ?? "unknown";
    if (options?.unfinishedOnly && status === "completed") {
      return itemResult(id, actionSafe, "unattempted", "blockedByPreflight", MESSAGE_UNATTEMPTED_BLOCKED);
    }
    return itemResult(id, actionSafe, "failed", resultCode, message);
  });
  const summary = summaryFor(actionSafe, results, options?.connectionEpoch ?? 0, {
    stopReason,
    stale: false,
    dispatched: false,
    reconciled: "skipped",
    message,
  });
  return {
    ...summary,
    status: "rejected",
  };
}

/**
 * Run one selected pause or record-removal operation.
 *
 * The returned promise resolves with a complete, display-safe summary; daemon
 * error text is never forwarded. Cancellation through `signal` removes its
 * abort listener before returning, even on preflight rejection or adapter
 * failure.
 */
export async function runSelectedControl(
  request: SelectedControlRequest,
): Promise<SelectedControlSummary> {
  const rawAction = (request as unknown as { action?: unknown } | null)?.action;
  const action: SelectedControlAction = isValidAction(rawAction) ? rawAction : "pause";
  if (!isValidAction(rawAction)) {
    const summary = summaryFor("pause", [], 0, {
      stopReason: "invalidAction",
      stale: false,
      dispatched: false,
      reconciled: "skipped",
      message: MESSAGE_INVALID_ACTION,
    });
    return {
      ...summary,
      status: "rejected",
      message: MESSAGE_INVALID_ACTION,
    };
  }

  const connectionEpoch =
    request !== null &&
    typeof request === "object" &&
    request.connection !== null &&
    typeof request.connection === "object" &&
    typeof request.connection.epoch === "number" &&
    Number.isSafeInteger(request.connection.epoch) &&
    request.connection.epoch >= 0
      ? request.connection.epoch
      : 0;

  const requestedMax = request.maxItems;
  const maxItems =
    typeof requestedMax === "number" &&
    Number.isInteger(requestedMax) &&
    requestedMax > 0
      ? Math.min(requestedMax, MAX_SELECTED_CONTROL_ITEMS)
      : MAX_SELECTED_CONTROL_ITEMS;
  const controlTimeoutMs = normalizeTimeout(
    request.controlTimeoutMs,
    DEFAULT_CONTROL_TIMEOUT_MS,
    MAX_CONTROL_TIMEOUT_MS,
  );
  const reconcileTimeoutMs = normalizeTimeout(
    request.reconcileTimeoutMs,
    DEFAULT_RECONCILE_TIMEOUT_MS,
    MAX_RECONCILE_TIMEOUT_MS,
  );
  const totalTimeoutMs = normalizeTimeout(
    request.totalTimeoutMs ?? request.operationTimeoutMs,
    DEFAULT_TOTAL_TIMEOUT_MS,
    MAX_TOTAL_TIMEOUT_MS,
  );

  const normalized = normalizeIds(request.selectedIds, maxItems);
  if (!normalized.ok) {
    const message =
      normalized.reason === "tooManySelected"
        ? MESSAGE_TOO_MANY
        : MESSAGE_INVALID_SELECTION;
    const summary = summaryFor(action, [], connectionEpoch, {
      stopReason: normalized.reason,
      stale: false,
      dispatched: false,
      reconciled: "skipped",
      message,
    });
    return {
      ...summary,
      status: "rejected",
      message,
    };
  }
  const ids = normalized.ids;

  const statusById = new Map<string, string>();
  if (Array.isArray(request.items)) {
    for (const item of request.items) {
      if (
        item !== null &&
        typeof item === "object" &&
        typeof item.id === "string" &&
        item.id.length > 0 &&
        !statusById.has(item.id)
      ) {
        statusById.set(item.id, typeof item.status === "string" ? item.status : "unknown");
      }
    }
  }
  const statusFor = (id: string): string => statusById.get(id) ?? "unknown";

  if (!isValidConnection(request.connection)) {
    return {
      ...summaryFor(action, [], connectionEpoch, {
        stopReason: "invalidConnection",
        stale: false,
        dispatched: false,
        reconciled: "skipped",
        message: MESSAGE_INVALID_CONNECTION,
      }),
      status: "rejected",
      message: MESSAGE_INVALID_CONNECTION,
    };
  }

  const connection = freezeConnection(request.connection);

  if (action === "removeRecord") {
    const removal = request.removal;
    if (
      removal === null ||
      typeof removal !== "object" ||
      (removal.intent !== "keep" &&
        removal.intent !== "recordOnly" &&
        removal.intent !== "delete")
    ) {
      return rejectedPreflight(
        action,
        ids,
        new Map<string, string>(),
        "invalidRemovalOptions",
        "invalidRemovalOptions",
        MESSAGE_INVALID_REMOVAL,
        { connectionEpoch },
      );
    }
    if (removal.intent === "delete") {
      return rejectedPreflight(
        action,
        ids,
        statusById,
        "deleteFilesUnsupported",
        "deleteFilesUnsupported",
        MESSAGE_DELETE_FILES_UNSUPPORTED,
        { connectionEpoch },
      );
    }
    const hasUnfinished = ids.some((id) => statusFor(id) !== "completed");
    if (removal.intent === "keep" && hasUnfinished) {
      return rejectedPreflight(
        action,
        ids,
        statusById,
        "unfinishedKeepRejected",
        "unfinishedKeepRejected",
        MESSAGE_REMOVE_KEEP_UNFINISHED,
        { unfinishedOnly: true, connectionEpoch },
      );
    }
    if (
      removal.intent === "recordOnly" &&
      hasUnfinished &&
      removal.acknowledgePartialCleanup !== true
    ) {
      return rejectedPreflight(
        action,
        ids,
        statusById,
        "partialCleanupConsentRequired",
        "partialCleanupConsentRequired",
        MESSAGE_REMOVE_CONSENT_REQUIRED,
        { unfinishedOnly: true, connectionEpoch },
      );
    }
  }

  const port = request.port;
  if (
    port === null ||
    typeof port !== "object" ||
    typeof (port as { bind?: unknown }).bind !== "function"
  ) {
    return rejectedPreflight(
      action,
      ids,
      statusById,
      "backendBindingUnsupported",
      "backendBindingUnsupported",
      MESSAGE_BACKEND_BINDING_UNSUPPORTED,
      { connectionEpoch },
    );
  }
  let candidateBinding: unknown;
  try {
    candidateBinding = port.bind(connection);
  } catch {
    candidateBinding = undefined;
  }
  if (!isValidBackendBinding(candidateBinding, connection)) {
    return rejectedPreflight(
      action,
      ids,
      statusById,
      "backendBindingUnsupported",
      "backendBindingUnsupported",
      MESSAGE_BACKEND_BINDING_UNSUPPORTED,
      { connectionEpoch },
    );
  }
  const binding = candidateBinding;

  const guardCandidate = (request as unknown as { guard?: unknown }).guard;
  if (
    guardCandidate === null ||
    typeof guardCandidate !== "object" ||
    typeof (guardCandidate as { acquire?: unknown }).acquire !== "function"
  ) {
    return rejectedPreflight(
      action,
      ids,
      statusById,
      "operationLockRequired",
      "operationLockRequired",
      MESSAGE_OPERATION_LOCK_REQUIRED,
      { connectionEpoch },
    );
  }
  let releaseGuard: (() => void) | null = null;
  try {
    const acquired = (guardCandidate as SelectedControlOperationGuard).acquire(
      connection,
    ) as unknown;
    if (typeof acquired === "function") {
      releaseGuard = acquired as () => void;
    } else if (acquired !== null && typeof acquired === "object") {
      const lease = acquired as { release?: unknown };
      if (typeof lease.release !== "function") {
        throw new Error("missing release");
      }
      const leaseRelease = lease.release as () => void;
      releaseGuard = () => leaseRelease.call(acquired);
    }
    if (releaseGuard === null) throw new Error("missing release");
  } catch {
    return rejectedPreflight(
      action,
      ids,
      statusById,
      "operationLockUnavailable",
      "operationLockUnavailable",
      MESSAGE_OPERATION_LOCK_UNAVAILABLE,
      { connectionEpoch },
    );
  }

  let stale = false;
  let dispatched = false;
  let stopReason: SelectedControlStopReason | null = null;
  const results: SelectedControlItemResult[] = [];
  let unfinishedRemovalAcknowledged = false;

  let guardReleased = false;
  let guardUnsafe = false;
  let pendingTracked = 0;
  let operationSettled = false;

  const releaseGuardSafely = (): void => {
    if (guardReleased) return;
    if (!operationSettled || pendingTracked > 0) return;
    if (guardUnsafe) return;
    guardReleased = true;
    const release = releaseGuard;
    releaseGuard = null;
    if (release !== null) {
      try {
        release();
      } catch {
        // The guard contract owns release errors; summary safety is unaffected.
      }
    }
  };

  const trackSettlement = <T>(
    promise: Promise<T>,
    isSafe: (settlement: TrackedSettlement<T>) => boolean,
  ): Promise<TrackedSettlement<T>> => {
    pendingTracked += 1;
    const finish = (settlement: TrackedSettlement<T>): TrackedSettlement<T> => {
      let safe = false;
      try {
        safe = isSafe(settlement);
      } catch {
        safe = false;
      }
      if (!safe) guardUnsafe = true;
      pendingTracked -= 1;
      releaseGuardSafely();
      return settlement;
    };
    return promise.then(
      (value) => finish({ kind: "fulfilled", value }),
      (error: unknown) => finish({ kind: "rejected", error }),
    );
  };

  const trackControlSettlement = (
    promise: Promise<SelectedControlAcknowledgement>,
    action: SelectedControlAction,
    id: string,
  ): Promise<ControlSettlementRecord> => {
    pendingTracked += 1;
    const finish = (
      settlement: TrackedSettlement<SelectedControlAcknowledgement>,
    ): ControlSettlementRecord => {
      const parsed = parseControlSettlement(settlement, action, id);
      if (!parsed.safe) guardUnsafe = true;
      pendingTracked -= 1;
      releaseGuardSafely();
      return parsed;
    };
    return promise.then(
      (value) => finish({ kind: "fulfilled", value }),
      (error: unknown) => finish({ kind: "rejected", error }),
    );
  };

  const safeIsCurrent = (): boolean => {
    try {
      if (typeof port.isCurrent !== "function") return true;
      return port.isCurrent(connection) === true;
    } catch {
      return false;
    }
  };

  let abortListener: (() => void) | null = null;
  let resolveAbort: (() => void) | null = null;
  const abortPromise = new Promise<void>((resolve) => {
    resolveAbort = resolve;
  });
  const signal = request.signal;
  let aborted = signal?.aborted === true;
  if (signal !== undefined && !aborted) {
    abortListener = () => {
      aborted = true;
      resolveAbort?.();
    };
    signal.addEventListener("abort", abortListener, { once: true });
  }

  let reconciled: SelectedControlReconcileStatus = "skipped";

  let clockProvider: (() => unknown) | null = null;
  let clockInvalid = false;
  let injectedClock: unknown;
  try {
    injectedClock = request.monotonicNow;
  } catch {
    clockInvalid = true;
  }
  if (!clockInvalid) {
    if (typeof injectedClock === "function") {
      clockProvider = injectedClock as () => unknown;
    } else if (injectedClock !== undefined && injectedClock !== null) {
      clockInvalid = true;
    } else {
      // Platform monotonic source only. Wall time (Date.now) is not
      // monotonic, so there is no synthetic fallback: an absent or unusable
      // platform source fails closed before dispatch. Every discovery/access
      // of the global `performance` object and its `now` accessor is guarded
      // so a throwing global getter also fails closed without leaking the
      // guard or abort listener (released in the operation finally below).
      try {
        const globalScope = globalThis as unknown as Record<string, unknown>;
        const platformPerformance = globalScope["performance"];
        if (
          platformPerformance !== null &&
          (typeof platformPerformance === "object" ||
            typeof platformPerformance === "function")
        ) {
          const nowCandidate = (platformPerformance as { now?: unknown }).now;
          if (typeof nowCandidate === "function") {
            const capturedPerformance = platformPerformance as {
              now: () => unknown;
            };
            const capturedNow = nowCandidate as () => unknown;
            clockProvider = () => capturedNow.call(capturedPerformance);
          } else {
            clockInvalid = true;
          }
        } else {
          clockInvalid = true;
        }
      } catch {
        clockInvalid = true;
        clockProvider = null;
      }
    }
  }
  let clockStarted = false;
  let lastClockSample = 0;
  let totalStartedAt = 0;
  const sampleMonotonicNow = (): boolean => {
    if (clockInvalid || clockProvider === null) {
      clockInvalid = true;
      return false;
    }
    let value: unknown;
    try {
      value = clockProvider();
    } catch {
      clockInvalid = true;
      return false;
    }
    if (typeof value !== "number" || !Number.isFinite(value)) {
      clockInvalid = true;
      return false;
    }
    if (clockStarted && value < lastClockSample) {
      clockInvalid = true;
      return false;
    }
    if (!clockStarted) {
      clockStarted = true;
      totalStartedAt = value;
    }
    lastClockSample = value;
    return true;
  };

  let totalTimer: ReturnType<typeof setTimeout> | null = null;
  let totalExpired = false;
  const totalDeadlineReached = (): boolean => {
    if (totalExpired) return true;
    if (clockInvalid) {
      if (dispatched) guardUnsafe = true;
      return true;
    }
    if (!sampleMonotonicNow()) {
      if (dispatched) guardUnsafe = true;
      return true;
    }
    const elapsed = lastClockSample - totalStartedAt;
    if (!Number.isFinite(elapsed)) {
      clockInvalid = true;
      if (dispatched) guardUnsafe = true;
      return true;
    }
    if (elapsed >= totalTimeoutMs) {
      totalExpired = true;
      return true;
    }
    return false;
  };
  const totalPromise = new Promise<{ kind: "timeout" }>((resolve) => {
    totalTimer = setTimeout(() => {
      totalExpired = true;
      resolve({ kind: "timeout" });
    }, totalTimeoutMs);
  });

  try {
    sampleMonotonicNow();
    for (let index = 0; index < ids.length; index++) {
      const id = ids[index];
      const itemStatus = statusFor(id);

      if (aborted) {
        stopReason = "aborted";
        for (let rest = index; rest < ids.length; rest++) {
          results.push(
            itemResult(ids[rest], action, "unattempted", "aborted", MESSAGE_UNATTEMPTED_STOPPED),
          );
        }
        break;
      }

      if (totalDeadlineReached()) {
        stopReason = "timeout";
        for (let rest = index; rest < ids.length; rest++) {
          results.push(
            itemResult(ids[rest], action, "unattempted", "timeout", MESSAGE_UNATTEMPTED_STOPPED),
          );
        }
        break;
      }

      if (!safeIsCurrent()) {
        stale = true;
        stopReason = "connectionChanged";
        for (let rest = index; rest < ids.length; rest++) {
          results.push(
            itemResult(
              ids[rest],
              action,
              "unattempted",
              "connectionChanged",
              MESSAGE_UNATTEMPTED_STOPPED,
            ),
          );
        }
        break;
      }

      if (action === "pause" && !isPauseEligible(itemStatus)) {
        results.push(
          itemResult(id, action, "failed", "ineligible", MESSAGE_PAUSE_INELIGIBLE),
        );
        continue;
      }

      let outcome:
        | { kind: "settled"; parsed: ControlSettlementRecord }
        | { kind: "deadline" }
        | { kind: "aborted" }
        | { kind: "abortedUnsent" }
        | { kind: "timeout" };
      let controlInvoked = false;
      let controlTimer: ReturnType<typeof setTimeout> | null = null;
      try {
        const controlAttempt: Promise<
          | { kind: "settled"; parsed: ControlSettlementRecord }
          | { kind: "deadline" }
          | { kind: "abortedUnsent" }
        > = Promise.resolve().then<
          | { kind: "settled"; parsed: ControlSettlementRecord }
          | { kind: "deadline" }
          | { kind: "abortedUnsent" }
        >(() => {
          if (totalDeadlineReached()) {
            return { kind: "deadline" as const };
          }
          if (aborted) {
            return { kind: "abortedUnsent" as const };
          }
          controlInvoked = true;
          dispatched = true;
          const controlPromise = new Promise<SelectedControlAcknowledgement>(
            (resolve) => {
              resolve(port.control(binding, action, id));
            },
          );
          return trackControlSettlement(controlPromise, action, id).then(
            (parsed) => ({ kind: "settled" as const, parsed }),
          );
        });
        const timeoutPromise = new Promise<{ kind: "timeout" }>((resolve) => {
          controlTimer = setTimeout(() => resolve({ kind: "timeout" }), controlTimeoutMs);
        });
        outcome = await Promise.race([
          controlAttempt,
          abortPromise.then(() => ({ kind: "aborted" as const })),
          timeoutPromise,
          totalPromise,
        ]);
      } catch {
        guardUnsafe = true;
        outcome = {
          kind: "settled",
          parsed: UNCONFIRMED_AMBIGUOUS_SETTLEMENT,
        };
      } finally {
        if (controlTimer !== null) clearTimeout(controlTimer);
      }

      if (outcome.kind === "deadline") {
        stopReason = "timeout";
        for (let rest = index; rest < ids.length; rest++) {
          results.push(
            itemResult(ids[rest], action, "unattempted", "timeout", MESSAGE_UNATTEMPTED_STOPPED),
          );
        }
        break;
      }

      if (
        outcome.kind === "abortedUnsent" ||
        (outcome.kind === "aborted" && !controlInvoked)
      ) {
        stopReason = "aborted";
        for (let rest = index; rest < ids.length; rest++) {
          results.push(
            itemResult(ids[rest], action, "unattempted", "aborted", MESSAGE_UNATTEMPTED_STOPPED),
          );
        }
        break;
      }

      if (outcome.kind === "aborted") {
        const currentStill = safeIsCurrent();
        if (!currentStill) stale = true;
        results.push(
          itemResult(
            id,
            action,
            "unconfirmed",
            "aborted",
            MESSAGE_UNCONFIRMED_AMBIGUOUS,
          ),
        );
        stopReason = "aborted";
        for (let rest = index + 1; rest < ids.length; rest++) {
          results.push(
            itemResult(ids[rest], action, "unattempted", "aborted", MESSAGE_UNATTEMPTED_STOPPED),
          );
        }
        break;
      }

      if (outcome.kind === "timeout") {
        if (!safeIsCurrent()) stale = true;
        results.push(
          itemResult(id, action, "unconfirmed", "timeout", MESSAGE_UNCONFIRMED_TIMEOUT),
        );
        stopReason = "timeout";
        for (let rest = index + 1; rest < ids.length; rest++) {
          results.push(
            itemResult(ids[rest], action, "unattempted", "timeout", MESSAGE_UNATTEMPTED_STOPPED),
          );
        }
        break;
      }

      const stillCurrent = safeIsCurrent();
      if (!stillCurrent) {
        stale = true;
        // An acknowledgment or failure on the old binding is never presented
        // as a fresh outcome for a replacement connection.
        results.push(
          itemResult(
            id,
            action,
            "unconfirmed",
            "connectionChanged",
            MESSAGE_UNCONFIRMED_CONNECTION,
          ),
        );
        stopReason = "connectionChanged";
        for (let rest = index + 1; rest < ids.length; rest++) {
          results.push(
            itemResult(
              ids[rest],
              action,
              "unattempted",
              "connectionChanged",
              MESSAGE_UNATTEMPTED_STOPPED,
            ),
          );
        }
        break;
      }

      const parsed = outcome.parsed;
      if (parsed.kind === "acknowledged") {
        const message = resultMessageForAcknowledged(action, itemStatus);
        if (action === "removeRecord" && itemStatus !== "completed") {
          unfinishedRemovalAcknowledged = true;
        }
        results.push(itemResult(id, action, "acknowledged", "acknowledged", message));
        continue;
      }
      if (parsed.kind === "failed") {
        results.push(itemResult(id, action, "failed", parsed.code, parsed.message));
        if (parsed.code === "notConnected") {
          stopReason = parsed.stopReason ?? "disconnected";
          for (let rest = index + 1; rest < ids.length; rest++) {
            results.push(
              itemResult(
                ids[rest],
                action,
                "unattempted",
                "disconnected",
                MESSAGE_UNATTEMPTED_STOPPED,
              ),
            );
          }
          break;
        }
        continue;
      }
      guardUnsafe = true;
      results.push(
        itemResult(id, action, "unconfirmed", parsed.code, parsed.message),
      );
      stopReason = parsed.stopReason;
      if (parsed.stale) stale = true;
      for (let rest = index + 1; rest < ids.length; rest++) {
        results.push(
          itemResult(
            ids[rest],
            action,
            "unattempted",
            stopReason,
            MESSAGE_UNATTEMPTED_STOPPED,
          ),
        );
      }
      break;
    }

    if (!stale && dispatched) {
      if (totalDeadlineReached()) {
        if (stopReason === null) stopReason = "timeout";
        reconciled = "failed";
      } else if (!safeIsCurrent()) {
        stale = true;
        reconciled = "skipped";
      } else {
        try {
          let reconcileTimer: ReturnType<typeof setTimeout> | null = null;
          const reconcileAttempt: Promise<
            | { kind: "ok"; value: unknown }
            | { kind: "error" }
            | { kind: "deadline" }
          > = Promise.resolve().then<
            | { kind: "ok"; value: unknown }
            | { kind: "error" }
            | { kind: "deadline" }
          >(() => {
            if (totalDeadlineReached()) {
              return { kind: "deadline" as const };
            }
            const reconcilePromise = new Promise<SelectedControlReconcileOutcome>(
              (resolve) => {
                resolve(port.reconcile(binding));
              },
            );
            return trackSettlement(reconcilePromise, () => true).then((settlement) =>
              settlement.kind === "fulfilled"
                ? { kind: "ok" as const, value: settlement.value }
                : { kind: "error" as const },
            );
          });
          let reconcileOutcome:
            | { kind: "ok"; value: unknown }
            | { kind: "error" }
            | { kind: "timeout" }
            | { kind: "deadline" } = { kind: "error" };
          try {
            const timeoutPromise = new Promise<{ kind: "timeout" }>((resolve) => {
              reconcileTimer = setTimeout(
                () => resolve({ kind: "timeout" }),
                reconcileTimeoutMs,
              );
            });
            reconcileOutcome = await Promise.race([
              reconcileAttempt,
              timeoutPromise,
              totalPromise,
            ]);
          } finally {
            if (reconcileTimer !== null) clearTimeout(reconcileTimer);
          }
          if (reconcileOutcome.kind === "deadline") {
            if (stopReason === null) stopReason = "timeout";
            reconciled = "failed";
          } else if (!safeIsCurrent()) {
            stale = true;
            reconciled = "skipped";
          } else if (
            reconcileOutcome.kind === "ok" &&
            isFreshReconcileOutcome(reconcileOutcome.value)
          ) {
            reconciled = "done";
          } else {
            reconciled = "failed";
          }
        } catch {
          if (safeIsCurrent()) {
            reconciled = "failed";
          } else {
            reconciled = "skipped";
            stale = true;
          }
        }
      }
    }
  } finally {
    if (signal !== undefined && abortListener !== null) {
      signal.removeEventListener("abort", abortListener);
    }
    if (totalTimer !== null) clearTimeout(totalTimer);
    operationSettled = true;
    releaseGuardSafely();
  }

  const counts = settleCounts(results);
  if (
    stopReason === null &&
    !dispatched &&
    results.length > 0 &&
    results.every((result) => result.code === "ineligible")
  ) {
    stopReason = "noEligibleItems";
  }
  const status: SelectedControlSummaryStatus = computeSummaryStatus(counts, stale);
  const finalMessage =
    stopReason === "noEligibleItems"
      ? MESSAGE_NO_ELIGIBLE
      : finalMessageFor(
          action,
          status,
          counts,
          stopReason,
          stale,
          reconciled,
          unfinishedRemovalAcknowledged,
        );
  return {
    action,
    status,
    ...counts,
    results,
    stopReason,
    stale,
    dispatched,
    reconciled,
    connectionEpoch: connection.epoch,
    message: finalMessage,
  };
}
