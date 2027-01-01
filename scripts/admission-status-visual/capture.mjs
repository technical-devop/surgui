// CI-only browser proof for the admission-status notice in the REAL
// App.svelte + REAL NativeQueueController. The only fake is the Tauri IPC
// seam (fixtures/tauri-core.ts, aliased by vite.visual.config.ts): synthetic
// correlated answers, no daemon, no files, no external network.
//
// Every state below is reached by clicking the real displayed buttons; the
// script only arms the mock's NEXT check/release reply through
// window.__VISUAL_PROOF__.control and then clicks. Nothing simulates DOM
// state or fakes a screenshot.
//
// Per viewport (desktop + 390px phone):
//   initial            connected, empty draft, no admission notice
//   ambiguous          one correlated add throws; notice is idle
//                      ("Outcome unclear...") and the unconfirmed link is
//                      kept separately, never in the draft
//   checking           Check status clicked with held check IPC
//                      ("Checking historical status…", button disabled)
//   intent             held check released as intent
//   committed          next check returns committed
//   inconclusive       next check returns inconclusive
//   dismissal-failure  Dismiss clicked, release IPC throws; notice kept
//   dismissal-timeout  Dismiss clicked, release IPC held past the real
//                      controller timeout; notice kept with timeout error
//   unavailable        Disconnect + Start bundled daemon (real buttons);
//                      notice remains but Check is disabled
//   dismissed          Dismiss on the unavailable notice clears it locally
//                      with zero release IPC, while the unconfirmed link
//                      still stays separate (never restored or resent);
//                      focus falls back to the Add input (#add-url)
//
// CI-only test-first tracer (fresh desktop page, run before existing
// scenarios; no screenshot):
//   selected-removal     connected eligible fixture with two distinct rows
//                        carrying valid daemon incarnations; both real row
//                        checkboxes selected, both checked + "2 selected" +
//                        selected Pause enabled as positive setup controls,
//                        zero retire/delete/remove/purge IPC, then the
//                        selected-record Remove action must be enabled.
//                        On the current baseline the real Remove control is
//                        still disabled, so this fails deterministically at
//                        selected-removal.desktop.remove-enabled. Once the
//                        product control is enabled, the existing admission,
//                        queue-pause, and retirement scenarios run unchanged.
//
// Independent selected-removal outcome scenario (fresh page per sub-run
// and viewport, same real App; the ready/confirm tracer above is unchanged):
//   selected-remove-requesting
//                        real Confirm with held retire IPC; exactly one
//                        chosen retire IPC and "Request 1 — Requesting…"
//   selected-remove-unconfirmed
//                        held request released as ambiguous; ordinal 1
//                        Unconfirmed, ordinal 2 Not attempted, exact one
//                        retire IPC and no automatic retry/other/delete/purge
//   selected-remove-requested
//                        fresh page, 2 valid ACKs; both ordinals REQUESTED,
//                        exactly chosen+other retire IPCs, no delete/purge
//   selected-remove-previous-connection
//                        retire held across real Disconnect + Start bundled
//                        daemon; previous-connection results are visible
//                        before the late ACK release, with no new retire IPC
//
// Independent queue scenario (fresh page per viewport, same real App):
//   queue-normal     mock snapshot armed, real Refresh clicked; the two
//                    synthetic queue rows are visible, none selected
//   queue-selected   real row checkbox for the first row checked
//                    ("1 selected", selected Pause enabled)
//   queue-busy       real selected Pause clicked with the pause IPC held
//                    ("Requesting…", button disabled + aria-busy)
//   queue-result     held pause released as an ACK; the report reads
//                    "Pause requested" under the caveat "Acknowledged means
//                    requested, not necessarily paused." — the chosen row
//                    itself is still shown active (ACK is not terminal)
//   queue-admission  the ambiguous add is submitted while the queue and
//                    its selection stay visible; the admission notice is
//                    kept separate and the queue is untouched by it
//
// Independent reveal scenario (fresh page per viewport, same real App):
//   reveal-hidden    ambiguous notice with the privacy warning and the
//                    real Reveal link button; the exact synthetic link is
//                    absent from the rendered DOM and the draft
//   reveal-shown     real Reveal link activated by keyboard (Enter) on
//                    the focused button; the exact synthetic original is
//                    shown as plain text and the button becomes Hide link
//   reveal-rehidden  real Hide link activated the same way; the exact
//                    link is absent from DOM and draft again and focus
//                    stays on the toggle
//
// Independent conditional record-retirement scenario (fresh page per
// viewport, same real App/QueueScreen/controller):
//   retire-selected       supported snapshot row with a valid daemon
//                         incarnation; selected detail Remove is enabled
//   retire-confirm        real Remove click opens the confirmation with the
//                         metadata-only/files-retained warning and keyboard
//                         focus on Confirm remove
//   retire-replaced       controlled same-ID replacement arrives via real
//                         Refresh; pending confirmation clears, Remove is
//                         disabled with the explanatory note, and no retire
//                         IPC is sent (never retarget)
//   retire-held           real Confirm remove with held retire IPC; busy
//                         note, row still present, one invocation
//   retire-acknowledged   held ACK released; at least one snapshot is
//                         observed after the fixture ACK (the first such
//                         invocation is fixture-tagged
//                         "post-ack-first-observed"; tagging shows timing
//                         only, so a concurrent poll could supply that
//                         read) and the real UI shows the row removed
//   retire-legacy-missing snapshot row omits the identity; disabled Remove
//                         plus the explanatory note, zero retire IPC
//   retire-legacy-malformed
//                         snapshot row carries a malformed token (sanitized
//                         away) at a distinct synthetic speed; the rendered
//                         speed is the DOM barrier proving this snapshot
//                         replaced the preceding missing snapshot; same
//                         disabled note, zero retire IPC
//   retire-reconnect      retire held across real Disconnect + Start bundled
//                         daemon (snapshot/frontend epoch changes); the
//                         persistent previous-connection record-removal
//                         notice is visible with its accessible Dismiss
//                         control, the warning is dismissed via that real
//                         button, and only then is the late ACK released:
//                         it is ignored with no notice resurrection, no row
//                         mutation, and no new retirement IPC
//   retire-rejected       daemon rejection after Confirm (fixed safe copy,
//                         raw code/detail absent), one invocation, no retry
//   retire-ambiguous      malformed/ambiguous reply after Confirm (fixed
//                         unconfirmed copy), one invocation, no retry/mutation
//
// Fixture assumptions: rows carry explicit daemon-issued UUID incarnations
// from sample.json (replacement/malformed values are synthetic too; none may
// enter reports), the product's capability is represented by supported
// snapshot incarnation + retire_from_queue_snapshot ACK, and connection epoch
// changes on real Disconnect/Start bundled daemon. Current product warning
// and persistent uncertainty-notice copies are asserted verbatim and may
// change with the pending correction.
//
// Pause is asserted from bounded IPC labels only (never ids): exactly one
// chosen-row pause_from_queue_snapshot call, no other/unknown pause, and
// no add/stop/remove/delete/control/bulk command caused by the pause step.
// Queue ids are asserted absent from visible page text at every step. The
// only mock is still the Tauri IPC seam; every state is reached by clicking
// real buttons/checkboxes, with window.__VISUAL_PROOF__.control only
// arming the mock's NEXT snapshot/pause reply before the click.
//
// At every step the proof asserts, from IPC counts only: checks never add
// or delete, dismiss releases only on the live connection, check/release
// ids match the issued reservation, and — outside the explicitly clicked
// reveal scenario — the ambiguous sample value never appears on the page
// or in the draft. In that scenario the exact synthetic original is shown
// only after the real Reveal link click and is absent again after Hide;
// its screenshot (PNG only) may contain it, but JSON outputs never do.
// The visible caveats are asserted
// verbatim too: a matching status record may belong to an earlier attempt
// and does not prove this request was admitted, is running, or that its
// file is safe; status alone must not be used to resend; Reveal link can
// show the original request only if available; unconfirmed links remain
// separate until explicitly restored; and checking never retries, adds, or
// deletes. After the local dismissal the only notice is gone, so the
// product's focus fallback lands on the Add input; that landing is
// observed (activeElement), never performed by this script.
//
// Outputs (CI artifact only): PNG screenshots, manifest.json (names,
// viewports, and bounded counts only — never URLs, args, tokens, page
// text, or admission/queue ids), and on failure a bounded fixed-schema
// diagnostics.json only. No failure screenshot is ever written: the page
// at failure may render forbidden synthetic values.
import { spawn } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { chromium } from "playwright";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(HERE, "..", "..");
const OUT_DIR =
  process.env.VISUAL_PROOF_OUT ?? path.join(REPO_ROOT, "artifacts", "admission-status-visual");
const HOST = "127.0.0.1";
const PORT = 1421;
const PROOF_URL = `http://${HOST}:${PORT}/scripts/admission-status-visual/proof.html`;
const SERVER_READY_TIMEOUT_MS = 30_000;
const WAIT_TIMEOUT_MS = 15_000;

const SAMPLE = JSON.parse(
  fs.readFileSync(path.join(HERE, "fixtures", "sample.json"), "utf8"),
);
const AMBIGUOUS_SIGNATURE = SAMPLE.ambiguous.split("?signature=")[1] ?? "";
// Path of the synthetic ambiguous link, used only for the generic batch
// display assertion below (boolean only; never written to any output).
const AMBIGUOUS_PATH = (() => {
  try {
    return new URL(SAMPLE.ambiguous).pathname;
  } catch {
    return "";
  }
})();
// Verbatim privacy warning rendered above every admission notice's
// Reveal/Hide toggle (App.svelte .admission-link-warning).
const REVEAL_PRIVACY_WARNING =
  "Warning: revealing shows the full original link for this attempt as plain text. Links can contain secrets and can be visible to anyone viewing this screen.";

// Collision prompt privacy tracer. The canary filename is synthetic test data
// only and must never reach manifest/diagnostics; the ordinary filename is
// used solely for the visible hidden/revealed/hidden-again screenshots.
const COLLISION_ENTERED_URL =
  "https://example.com/admission/collision-request.iso";
const COLLISION_CANARY_HOST = "canary.invalid";
const COLLISION_CANARY_TOKEN = "synthetic-collision-token-7f3a2b";
const COLLISION_CANARY_FILENAME = `https://${COLLISION_CANARY_HOST}/admission/collision-canary.zip?token=${COLLISION_CANARY_TOKEN}`;
function collisionNumberedName(filename) {
  const dot = filename.lastIndexOf(".");
  if (dot > 0) return `${filename.slice(0, dot)} (1)${filename.slice(dot)}`;
  return `${filename} (1)`;
}
const COLLISION_CANARY_NUMBERED_NAME = collisionNumberedName(COLLISION_CANARY_FILENAME);
const COLLISION_ORDINARY_ENTERED_URL =
  "https://example.com/admission/sample-archive.zip";
const COLLISION_ORDINARY_FILENAME = "sample-archive.zip";
const COLLISION_ORDINARY_NUMBERED_NAME =
  collisionNumberedName(COLLISION_ORDINARY_FILENAME);

// Queue scenario rows live in the same fixture sample the IPC mock serves
// (single source; capture only ever reads names + ids for locators and
// absence assertions — ids never enter the manifest, see writeManifest).
const QUEUE_ROWS = SAMPLE.queueRows ?? [];
const CHOSEN_QUEUE_ROW = QUEUE_ROWS[0] ?? null;
const OTHER_QUEUE_ROW = QUEUE_ROWS[1] ?? null;
const QUEUE_IDS = QUEUE_ROWS.map((row) => row.id).filter(Boolean);
// The product's safeSelectedName (queue/selected-pause.ts) renders result
// names with "." replaced by "·"; assert the report line in that form.
const CHOSEN_QUEUE_RESULT_NAME = CHOSEN_QUEUE_ROW
  ? CHOSEN_QUEUE_ROW.name.replace(/\./g, "·")
  : "";
const OTHER_QUEUE_NAME = OTHER_QUEUE_ROW?.name ?? "";

const RETIRE = SAMPLE.retire ?? {};
const RECORD_INCARNATION_RE =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const RETIRE_REPLACEMENT_NAME = RETIRE.replacementName ?? "";
const RETIRE_REPLACEMENT_INCARNATION = RETIRE.replacementIncarnation ?? "";
const RETIRE_MALFORMED_INCARNATION = RETIRE.malformedIncarnation ?? "";
const RETIRE_MALFORMED_SPEED_BPS = RETIRE.malformedSpeedBps ?? 0;
// Mirrors queue.ts formatBytes/trim for the MB range these synthetic speeds
// live in; only used to recognise the malformed row's rendered speed label.
function syntheticMbSpeedLabel(bps) {
  const rounded = Math.round((bps / 1_000_000) * 10) / 10;
  const text = Number.isInteger(rounded) ? `${rounded}.0` : `${rounded}`;
  return `${text} MB/s`;
}
const CHOSEN_SPEED_LABEL = syntheticMbSpeedLabel(CHOSEN_QUEUE_ROW?.speedBps ?? 0);
const MALFORMED_SPEED_LABEL = syntheticMbSpeedLabel(RETIRE_MALFORMED_SPEED_BPS);
const RETIRE_REJECTED_RAW_ERROR = RETIRE.rejectedRawError ?? "";
const RETIRE_REJECTED_CODE = RETIRE_REJECTED_RAW_ERROR.split(":")[0].trim();
// Current product copy (QueueScreen/controller); warning copy may change with
// the pending correction, so keep these as named contract assumptions.
const REMOVE_CONFIRM_WARNING =
  "Removing retires only the queue record metadata for the captured row identity. Completed final files, partial working files, and backups remain. Partial bytes may change.";
const REMOVE_UNAVAILABLE_NOTE =
  "Record removal is unavailable for this selection. The current daemon snapshot did not include a matching supported immutable record identity; nothing was removed.";
const REMOVE_BUSY_NOTE = "Sending to daemon… state settles asynchronously.";
const RETIRE_REJECTED_MESSAGE =
  "The selected row changed or no longer exists before removal. Nothing was retargeted or removed.";
const RETIRE_UNCONFIRMED_MESSAGE =
  "Record removal could not be confirmed. The daemon may finish it later or after a restart; nothing was retried automatically.";
// Current product's persistent previous-connection uncertainty notice
// (QueueScreen .bulk-uncertain-text + controller record retirement notice).
const RETIRE_RECONNECT_NOTICE =
  "A record-only removal request from the previous connection may have been sent and may have completed. Its outcome was not confirmed and it was not retried automatically.";
const RETIRE_RECONNECT_DISMISS_LABEL = "Dismiss record removal warning";
const REMOVE_UNAVAILABLE_LABEL_SUFFIX =
  "(unavailable — no matching supported record identity)";
// Selected-removal outcome copy (QueueScreen selectedRetireStatusLabel +
// controller SELECTED_RETIRE_UNCONFIRMED_NOTICE); asserted verbatim.
const SELECTED_REMOVE_REQUESTING_LABEL = "Requesting…";
const SELECTED_REMOVE_UNCONFIRMED_LABEL =
  "Unconfirmed — may already have happened; do not retry automatically";
const SELECTED_REMOVE_NOT_ATTEMPTED_LABEL =
  "Not attempted — no request was sent for this captured record";
const SELECTED_REMOVE_REQUESTED_LABEL =
  "REQUESTED — acknowledgement only, not confirmation the record was removed";
const SELECTED_REMOVE_UNCONFIRMED_NOTICE =
  "Selected record removal could not be confirmed. One or more requests may have completed, so some selected records may already have been removed. Nothing was retried automatically; check the queue before taking further action.";
// Compact queue-guidance copy (QueueScreen .select-details /
// .bulk-action-details): the short lines stay always visible outside the
// closed native disclosures; the long caveat paragraphs live inside them.
// Asserted verbatim by id/visibility below; never written to outputs.
const QUEUE_GUIDANCE_SELECT_SHORT = "Visible selections only. Remove keeps files.";
const QUEUE_GUIDANCE_BULK_SHORT = "Entire queue, not just filtered rows.";
const QUEUE_GUIDANCE_SELECT_PAUSE_SNIPPET =
  "Acknowledged means Pause was requested, not necessarily paused.";
const QUEUE_GUIDANCE_SELECT_REMOVE_SNIPPET =
  "Remove is record-only and keeps downloaded files.";
const QUEUE_GUIDANCE_SELECT_STOP_SNIPPET = "Selected Stop is unavailable.";
const QUEUE_GUIDANCE_BULK_SNIPPET =
  "Pause targets everything except completed, paused, and error rows";

// Every synthetic value that must never enter manifest/diagnostics text.
// Incarnation values are synthetic daemon tokens, not secrets in production,
// but the proof treats them as raw identifiers that stay off reports.
const RETIRE_INCARNATIONS = [
  ...new Set(
    [
      ...QUEUE_ROWS.map((row) => row.incarnation),
      RETIRE_REPLACEMENT_INCARNATION,
    ].filter((value) => typeof value === "string" && value.length > 0),
  ),
];
const REPORT_FORBIDDEN_VALUES = [
  SAMPLE.ambiguous,
  AMBIGUOUS_SIGNATURE,
  AMBIGUOUS_PATH,
  "signature=",
  "Bearer",
  "01234567-89ab",
  COLLISION_ENTERED_URL,
  COLLISION_CANARY_HOST,
  COLLISION_CANARY_TOKEN,
  COLLISION_CANARY_FILENAME,
  COLLISION_CANARY_NUMBERED_NAME,
  RETIRE_MALFORMED_INCARNATION,
  RETIRE_REJECTED_RAW_ERROR,
  RETIRE_REJECTED_CODE,
  ...QUEUE_IDS,
  ...RETIRE_INCARNATIONS,
].filter((value) => typeof value === "string" && value.length > 0);

const VIEWPORTS = [
  { id: "desktop", width: 1280, height: 800, isMobile: false, hasTouch: false },
  { id: "phone390", width: 390, height: 844, isMobile: true, hasTouch: true },
];

fs.mkdirSync(OUT_DIR, { recursive: true });

const checks = [];
const screenshots = [];
const overflowByState = {};
const ipcByViewport = {};
const queuePauseByViewport = {};
const retireByViewport = {};
let externalBlocked = 0;
let consoleErrorCount = 0;
let pageErrorCount = 0;
let currentStep = "startup";
let currentViewport = "none";
let lastControlGeometry = null;
let lastToggleDiagnostics = null;

const TOGGLE_ACTION_OUTCOMES = new Set(["pending", "ok", "timeout", "other"]);
const TOGGLE_LABEL_RE = /^collision-(?:privacy|hidden|hidden-again)\.[a-z-]+$/;
const TOGGLE_CHECK_SUFFIXES = new Set([
  "toggle-geometry",
  "toggle-visible",
  "toggle-enabled",
  "toggle-viewport",
  "toggle-hit-target",
  "scroll-timeout",
  "scroll-other",
  "click-timeout",
  "click-other",
]);

class ProofFailure extends Error {
  constructor(checkId, message) {
    super(message);
    this.checkId = checkId;
  }
}

function recordCheck(id, pass) {
  checks.push({ id, pass: pass === true });
  if (pass !== true) throw new ProofFailure(id, `check failed: ${id}`);
}

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function waitFor(fn, label) {
  const deadline = Date.now() + WAIT_TIMEOUT_MS;
  for (;;) {
    try {
      const value = await fn();
      if (value) return value;
    } catch {
      // Page may be mid-navigation; keep polling until the deadline.
    }
    if (Date.now() > deadline) throw new ProofFailure(`wait:${label}`, `timed out: ${label}`);
    await sleep(100);
  }
}

async function startServer() {
  const viteBin = path.join(REPO_ROOT, "node_modules", "vite", "bin", "vite.js");
  if (!fs.existsSync(viteBin)) {
    throw new ProofFailure("server:vite-missing", "product vite binary not found (run npm ci first)");
  }
  const child = spawn(
    process.execPath,
    [
      viteBin,
      "--config",
      path.join(HERE, "vite.visual.config.ts"),
      "--host",
      HOST,
      "--port",
      String(PORT),
      "--strictPort",
    ],
    { cwd: REPO_ROOT, stdio: ["ignore", "ignore", "pipe"] },
  );
  let exited = null;
  child.once("exit", (code) => {
    exited = code;
  });
  const deadline = Date.now() + SERVER_READY_TIMEOUT_MS;
  for (;;) {
    if (exited !== null) {
      throw new ProofFailure("server:exited", `vite exited early (code ${exited})`);
    }
    try {
      const res = await fetch(PROOF_URL, { signal: AbortSignal.timeout(2000) });
      if (res.ok) return child;
    } catch {
      // Not up yet.
    }
    if (Date.now() > deadline) {
      child.kill("SIGKILL");
      throw new ProofFailure("server:ready-timeout", "loopback proof server never became ready");
    }
    await sleep(200);
  }
}

async function stopServer(child) {
  if (!child || child.exitCode !== null) return;
  child.kill("SIGTERM");
  await sleep(300);
  if (child.exitCode === null) child.kill("SIGKILL");
}

async function proofCalls(page) {
  return page.evaluate(() => {
    const proof = window.__VISUAL_PROOF__;
    return proof ? proof.calls.map((c) => ({ command: c.command, label: c.label })) : null;
  });
}

async function proofAdmission(page) {
  return page.evaluate(() => {
    const proof = window.__VISUAL_PROOF__;
    if (!proof) return null;
    return {
      ...proof.admission,
      heldChecks: proof.control.heldCounts().checks,
      heldReleases: proof.control.heldCounts().releases,
    };
  });
}

async function snapshotProof(page) {
  return { calls: await proofCalls(page), admission: await proofAdmission(page) };
}

function addCount(calls) {
  return calls.filter(
    (c) =>
      c.command === "add_correlated_admission" ||
      c.command === "add_download" ||
      c.command === "add_download_with_options",
  ).length;
}

function otherAddCount(calls) {
  return calls.filter(
    (c) => c.command === "add_download" || c.command === "add_download_with_options",
  ).length;
}

function deleteCount(calls) {
  return calls.filter((c) => /delete|remove/.test(c.command)).length;
}

function commandCounts(calls) {
  const counts = {};
  for (const call of calls) counts[call.command] = (counts[call.command] ?? 0) + 1;
  return counts;
}

function addLabelCounts(calls) {
  const counts = {};
  for (const call of calls) {
    if (call.command.startsWith("add_")) counts[call.label] = (counts[call.label] ?? 0) + 1;
  }
  return counts;
}

// Bounded pause labels only: the fixture resolves the row id internally
// and records "chosen" / "other" / "unknown"; ids never leave the page.
function pauseLabelCounts(calls) {
  const counts = { chosen: 0, other: 0, unknown: 0 };
  for (const call of calls) {
    if (call.command === "pause_from_queue_snapshot" && call.label in counts) {
      counts[call.label] += 1;
    }
  }
  return counts;
}

function commandDeltaCount(beforeCalls, afterCalls, predicate) {
  const count = (calls) => calls.filter((c) => predicate(c.command)).length;
  return count(afterCalls) - count(beforeCalls);
}

async function proofQueuePause(page) {
  return page.evaluate(() => {
    const proof = window.__VISUAL_PROOF__;
    return proof ? { heldPauses: proof.control.heldCounts().pauses ?? 0 } : null;
  });
}

async function proofRetire(page) {
  return page.evaluate(() => {
    const proof = window.__VISUAL_PROOF__;
    return proof ? { heldRetires: proof.control.heldCounts().retires ?? 0 } : null;
  });
}

function retireLabelCounts(calls) {
  const labels = {
    chosen: 0,
    other: 0,
    "stale-token": 0,
    "stale-epoch": 0,
    unsupported: 0,
    malformed: 0,
    missing: 0,
    unknown: 0,
  };
  for (const call of calls) {
    if (call.command === "retire_from_queue_snapshot" && call.label in labels) {
      labels[call.label] += 1;
    }
  }
  return labels;
}

function retireInvocationCount(calls) {
  return calls.filter((call) => call.command === "retire_from_queue_snapshot").length;
}

function snapshotCommandCount(calls) {
  return calls.filter((call) => call.command === "list_downloads_snapshot").length;
}

// First snapshot observed after an applying retire ACK: the fixture labels
// only the first snapshot invoked after the ACK mutation as
// "post-ack-first-observed"; every other snapshot stays "unknown". The
// tag reflects invocation timing only, not the caller, so a concurrent
// scheduled poll could supply that first observed read. Counting it can
// therefore show at least one post-ACK snapshot was observed, never that
// the retire action itself issued it or how many snapshots in total
// followed the ACK.
function postAckFirstObservedCount(calls) {
  return calls.filter(
    (call) =>
      call.command === "list_downloads_snapshot" && call.label === "post-ack-first-observed",
  ).length;
}

async function assertQueueIdsAbsent(page, checkId) {
  const text = await pageText(page);
  const value = await textareaValue(page);
  recordCheck(
    checkId,
    QUEUE_IDS.every((id) => id && !text.includes(id) && !value.includes(id)),
  );
}

// Counts-only invariants for the pause step: exactly the chosen row is
// paused (delta +1 chosen, no other/unknown), and the pause step causes
// no add, stop, remove, delete, single-row control, or bulk command.
function recordQueuePauseInvariants(state, viewportId, before, after) {
  const beforeLabels = pauseLabelCounts(before.calls);
  const afterLabels = pauseLabelCounts(after.calls);
  recordCheck(
    `${state}.${viewportId}.only-chosen-pause`,
    afterLabels.chosen === beforeLabels.chosen + 1 &&
      afterLabels.other === beforeLabels.other &&
      afterLabels.unknown === beforeLabels.unknown,
  );
  recordCheck(
    `${state}.${viewportId}.pause-no-add`,
    addCount(after.calls) === addCount(before.calls),
  );
  recordCheck(
    `${state}.${viewportId}.pause-no-stop-remove-delete-control`,
    commandDeltaCount(
      before.calls,
      after.calls,
      (command) =>
        /stop|delete|remove/.test(command) ||
        command === "control_download" ||
        command === "bulk_control",
    ) === 0,
  );
}

async function textareaValue(page) {
  return page.locator("#add-url").inputValue();
}

async function pageText(page) {
  return page.evaluate(() => document.body?.innerText ?? "");
}

async function assertAmbiguousAbsent(page, checkId) {
  const text = await pageText(page);
  const value = await textareaValue(page);
  recordCheck(
    checkId,
    !text.includes(SAMPLE.ambiguous) &&
      !value.includes(SAMPLE.ambiguous) &&
      !text.includes(AMBIGUOUS_SIGNATURE) &&
      !value.includes(AMBIGUOUS_SIGNATURE),
  );
}

// Generic batch projection: the controller's batchResult labels every
// result line with batchLinkDisplayLabel (queue.ts), i.e. "Link N", so the
// batch display never echoes the submitted host/path/query. .batch-status
// has text-transform: uppercase in App.svelte, so read exact DOM
// textContent (not innerText) for both the status and the generic label.
// Boolean only — the path value itself never enters any output file.
async function batchRowTexts(page) {
  return page.evaluate(() =>
    Array.from(document.querySelectorAll(".batch-row")).map((row) => ({
      status: row.querySelector(".batch-status")?.textContent ?? "",
      url: row.querySelector(".batch-url")?.textContent ?? "",
    })),
  );
}

async function assertGenericBatchLink(page, checkId) {
  await waitFor(async () => {
    const rows = await batchRowTexts(page);
    return rows.length === 1 &&
      rows[0].url === "Link 1" &&
      rows[0].status === "Unconfirmed"
      ? rows
      : null;
  }, `${checkId}:batch-generic-link-visible`);
  const rows = await batchRowTexts(page);
  const text = await pageText(page);
  recordCheck(
    checkId,
    rows.length === 1 &&
      rows[0].url === "Link 1" &&
      rows[0].status === "Unconfirmed" &&
      (AMBIGUOUS_PATH === "" || !rows[0].url.includes(AMBIGUOUS_PATH)) &&
      (AMBIGUOUS_PATH === "" || !text.includes(AMBIGUOUS_PATH)),
  );
}

// Boolean-only check for arbitrary synthetic values across rendered text,
// attributes, serialized DOM, text nodes, form controls, and the draft. Used
// to assert the collision filename and its derived numbered name stay out of
// the DOM until explicit disclosure and after Hide.
async function valuesAbsentFromDom(page, values) {
  return page.evaluate((forbidden) => {
    const wanted = forbidden.filter(
      (value) => typeof value === "string" && value.length > 0,
    );
    if (wanted.length === 0) return true;
    const root = document.documentElement;
    const html = root?.outerHTML ?? "";
    const text = document.body?.textContent ?? "";
    const inner = document.body?.innerText ?? "";
    const draftEl = document.querySelector("#add-url");
    const draft = draftEl instanceof HTMLTextAreaElement ? draftEl.value : "";
    const textNodes = [];
    if (root) {
      const walker = document.createTreeWalker(root, NodeFilter.SHOW_TEXT);
      let node = walker.nextNode();
      while (node) {
        textNodes.push(node.nodeValue ?? "");
        node = walker.nextNode();
      }
    }
    const attrValues = [];
    for (const el of Array.from(document.querySelectorAll("*"))) {
      for (const attr of Array.from(el.attributes)) attrValues.push(attr.value);
    }
    const controlValues = [];
    for (const el of Array.from(
      document.querySelectorAll("input, textarea, select, option"),
    )) {
      if (el instanceof HTMLInputElement || el instanceof HTMLTextAreaElement) {
        controlValues.push(el.value);
      } else if (el instanceof HTMLOptionElement) {
        controlValues.push(el.value, el.text);
      } else if (el instanceof HTMLSelectElement) {
        controlValues.push(el.value);
      }
    }
    const haystacks = [html, text, inner, draft, ...textNodes, ...attrValues, ...controlValues];
    return wanted.every((value) => haystacks.every((haystack) => !haystack.includes(value)));
  }, values);
}

function collisionActionCounts(calls) {
  const counts = { replace: 0, download_anyway: 0, cancel: 0, unknown: 0 };
  for (const call of calls) {
    if (call.command !== "resolve_download_collision") continue;
    if (call.label in counts) counts[call.label] += 1;
    else counts.unknown += 1;
  }
  return counts;
}

function collisionDecisionCount(calls) {
  return calls.filter((call) => call.command === "resolve_download_collision").length;
}

function recordCollisionStep(state, viewportId, before, after, expected = {}) {
  const beforeLabels = collisionActionCounts(before.calls);
  const afterLabels = collisionActionCounts(after.calls);
  recordCheck(
    `${state}.${viewportId}.no-auto-decision`,
    afterLabels.replace === beforeLabels.replace &&
      afterLabels.download_anyway === beforeLabels.download_anyway &&
      afterLabels.unknown === beforeLabels.unknown &&
      afterLabels.cancel === beforeLabels.cancel + (expected.cancel ?? 0),
  );
  recordCheck(
    `${state}.${viewportId}.no-retry-or-add`,
    addCount(after.calls) === addCount(before.calls) + (expected.adds ?? 0) &&
      commandDeltaCount(
        before.calls,
        after.calls,
        (command) => /retry|recover/.test(command),
      ) === 0,
  );
  recordCheck(
    `${state}.${viewportId}.no-other-mutation`,
    commandDeltaCount(
      before.calls,
      after.calls,
      (command) =>
        /delete|remove/.test(command) ||
        command === "discard_download_collision" ||
        command === "control_download" ||
        command === "bulk_control",
    ) === 0,
  );
  if (expected.noIpc === true) {
    recordCheck(
      `${state}.${viewportId}.local-only-no-ipc`,
      after.calls.length === before.calls.length,
    );
  }
}

async function waitForCollisionDialogOpen(page, label) {
  return waitFor(
    () =>
      page.evaluate(() => {
        const dialog = document.querySelector("dialog.collision-dialog");
        if (!(dialog instanceof HTMLDialogElement)) return null;
        const open = dialog.open || dialog.hasAttribute("open");
        const rect = dialog.getBoundingClientRect();
        const style = getComputedStyle(dialog);
        return open &&
          rect.width > 0 &&
          rect.height > 0 &&
          style.display !== "none" &&
          style.visibility !== "hidden"
          ? true
          : null;
      }),
    label,
  );
}

async function waitForCollisionDialogClosed(page, label) {
  return waitFor(async () => {
    const open = await page.evaluate(() => {
      const dialog = document.querySelector("dialog.collision-dialog");
      if (!(dialog instanceof HTMLDialogElement)) return false;
      return dialog.open || dialog.hasAttribute("open");
    });
    return open ? null : true;
  }, label);
}

async function waitForExactVisibleDialogText(page, expected, label) {
  return waitFor(async () => {
    const found = await page.evaluate((value) => {
      const dialog = document.querySelector("dialog.collision-dialog");
      if (!(dialog instanceof HTMLElement)) return false;
      const visible = (el) => {
        if (!(el instanceof HTMLElement)) return false;
        const rect = el.getBoundingClientRect();
        const style = getComputedStyle(el);
        return rect.width > 0 &&
          rect.height > 0 &&
          style.display !== "none" &&
          style.visibility !== "hidden";
      };
      const candidates = [dialog, ...Array.from(dialog.querySelectorAll("*"))];
      if (
        candidates.some(
          (el) =>
            el instanceof HTMLElement &&
            (el.textContent ?? "").trim() === value &&
            visible(el),
        )
      ) {
        return true;
      }
      const walker = document.createTreeWalker(dialog, NodeFilter.SHOW_TEXT);
      let node = walker.nextNode();
      while (node) {
        if ((node.nodeValue ?? "").trim() === value) {
          const parent = node.parentElement;
          if (parent !== null && visible(parent)) return true;
        }
        node = walker.nextNode();
      }
      return false;
    }, expected);
    return found ? true : null;
  }, label);
}

async function collisionDialogWarningAndToggle(page) {
  return page.evaluate(() => {
    const dialog = document.querySelector("dialog.collision-dialog");
    if (!(dialog instanceof HTMLElement)) {
      return { warning: false, action: null };
    }
    const text = dialog.innerText ?? "";
    const warning = /filename\s+may\s+contain\s+sensitive\s+information\./i.test(text);
    const buttons = Array.from(dialog.querySelectorAll("button")).filter(
      (button) =>
        !button.disabled &&
        /^(reveal|hide)\b/i.test((button.getAttribute("aria-label") ?? button.textContent ?? "").trim()),
    );
    return {
      warning,
      action: buttons.length === 1 ? buttons[0].getAttribute("aria-label") ?? buttons[0].textContent ?? "" : null,
    };
  });
}

// Stricter than assertAmbiguousAbsent for the reveal scenario: the exact
// synthetic original and its signature must be absent from the whole
// rendered DOM (outerHTML + every text node), not just visible innerText,
// and from the draft textarea's current value. Boolean only — the values
// themselves never enter any check record or output file.
async function sensitiveAbsentFromDom(page) {
  return page.evaluate(
    ([url, signature]) => {
      const html = document.documentElement?.outerHTML ?? "";
      const text = document.body?.textContent ?? "";
      const draftEl = document.querySelector("#add-url");
      const draft = draftEl instanceof HTMLTextAreaElement ? draftEl.value : "";
      return (
        !html.includes(url) &&
        !html.includes(signature) &&
        !text.includes(url) &&
        !text.includes(signature) &&
        !draft.includes(url) &&
        !draft.includes(signature)
      );
    },
    [SAMPLE.ambiguous, AMBIGUOUS_SIGNATURE],
  );
}

// The Reveal/Hide toggle is one persistent button; after keyboard
// activation focus must still be on that same element.
async function toggleButtonHasFocus(page) {
  return page.evaluate(() => {
    const active = document.activeElement;
    return (
      active instanceof HTMLButtonElement &&
      active === document.querySelector('button[data-admission-action="reveal"]')
    );
  });
}

// Reveal/Hide are local UI only: a toggle must cause zero IPC of any
// kind (which subsumes add/delete/retry/recover) — asserted from call
// counts only, never args.
function recordToggleNoIpc(state, viewportId, before, after) {
  recordCheck(
    `${state}.${viewportId}.no-ipc-on-toggle`,
    after.calls.length === before.calls.length,
  );
  recordCheck(
    `${state}.${viewportId}.no-retry-recover-on-toggle`,
    commandDeltaCount(
      before.calls,
      after.calls,
      (command) => /retry|recover/.test(command),
    ) === 0,
  );
}

// Counts-only invariants for a step in which no add/delete may happen and
// the correlated check/release totals must move by exactly the expected
// amounts (usually zero). Args and ids never leave the page.
function recordStepInvariants(state, viewportId, before, after, expected) {
  recordCheck(
    `${state}.${viewportId}.no-add`,
    addCount(after.calls) === addCount(before.calls) && otherAddCount(after.calls) === 0,
  );
  recordCheck(`${state}.${viewportId}.no-delete`, deleteCount(after.calls) === 0);
  recordCheck(
    `${state}.${viewportId}.check-matched`,
    after.admission.checkMatched === before.admission.checkMatched + (expected.checks ?? 0) &&
      after.admission.checkUnmatched === 0,
  );
  recordCheck(
    `${state}.${viewportId}.release-matched`,
    after.admission.releaseMatched ===
      before.admission.releaseMatched + (expected.releases ?? 0) &&
      after.admission.releaseUnmatched === 0,
  );
}

// Counts-only invariants for one retirement step: exact retire invocations,
// no automatic retry/recover call, no legacy delete/remove fallback, no
// per-row/bulk control, no add/pause, and only the chosen row label.
function recordRetireCounts(state, viewportId, before, after, expectedRetire) {
  const beforeLabels = retireLabelCounts(before.calls);
  const afterLabels = retireLabelCounts(after.calls);
  recordCheck(
    `${state}.${viewportId}.retire-invocations-exact`,
    retireInvocationCount(after.calls) ===
      retireInvocationCount(before.calls) + expectedRetire,
  );
  recordCheck(
    `${state}.${viewportId}.retire-chosen-only`,
    afterLabels.chosen === beforeLabels.chosen + expectedRetire &&
      afterLabels.other === beforeLabels.other &&
      afterLabels["stale-token"] === beforeLabels["stale-token"] &&
      afterLabels["stale-epoch"] === beforeLabels["stale-epoch"] &&
      afterLabels.unsupported === beforeLabels.unsupported &&
      afterLabels.malformed === beforeLabels.malformed &&
      afterLabels.missing === beforeLabels.missing &&
      afterLabels.unknown === beforeLabels.unknown,
  );
  recordCheck(
    `${state}.${viewportId}.no-retry-recover`,
    commandDeltaCount(
      before.calls,
      after.calls,
      (command) => /retry|recover/.test(command),
    ) === 0,
  );
  recordCheck(
    `${state}.${viewportId}.no-extra-mutation`,
    commandDeltaCount(
      before.calls,
      after.calls,
      (command) =>
        /delete|remove/.test(command) ||
        command === "control_download" ||
        command === "bulk_control" ||
        command === "pause_from_queue_snapshot" ||
        /^add_/.test(command),
    ) === 0,
  );
}

// Boolean-only synthetic-value absence check: no incarnation token, malformed
// fixture token, rejected raw error detail, signature, or queue/admission id
// may appear in visible text, the draft, or (for non-id secrets) outerHTML.
async function assertRetireSecretsAbsent(page, checkId) {
  const ignoredTextOnly = new Set(["signature=", "Bearer"]);
  const queueIdSet = new Set(QUEUE_IDS);
  const textForbidden = REPORT_FORBIDDEN_VALUES.filter((value) => !ignoredTextOnly.has(value));
  const htmlForbidden = textForbidden.filter((value) => !queueIdSet.has(value));
  const result = await page.evaluate(
    ([htmlValues, textValues]) => {
      const html = document.documentElement?.outerHTML ?? "";
      const text = document.body?.textContent ?? "";
      const draftEl = document.querySelector("#add-url");
      const draft = draftEl instanceof HTMLTextAreaElement ? draftEl.value : "";
      const clean = (value) =>
        typeof value !== "string" ||
        value.length === 0 ||
        (!text.includes(value) && !draft.includes(value));
      const htmlClean = (value) =>
        typeof value !== "string" || value.length === 0 || !html.includes(value);
      return htmlValues.every(htmlClean) && textValues.every(clean);
    },
    [htmlForbidden, textForbidden],
  );
  recordCheck(checkId, result);
}

// Rendered speed of one queue row (first .row-meta span), matched by exact
// row name; "" when the row is absent. Used only as a boolean DOM barrier.
async function rowSpeedLabel(page, name) {
  return page.evaluate((rowName) => {
    const rows = Array.from(document.querySelectorAll("li.row"));
    const row = rows.find(
      (item) => (item.querySelector(".row-name")?.textContent ?? "").trim() === rowName,
    );
    return (row?.querySelector(".row-meta span")?.textContent ?? "").trim();
  }, name);
}

function boundedGeometryNumber(value, min, max) {
  const number =
    typeof value === "number" && Number.isFinite(value) ? value : 0;
  return Math.round(Math.min(max, Math.max(min, number)));
}

async function recordControlInViewport(page, locator, checkId) {
  // Center the real control in its nearest scrollable viewport before
  // measuring; Playwright's scrollIntoViewIfNeeded can leave an edge just
  // outside the viewport (e.g. bottom 801 in an 800px viewport). Then
  // require its full box (left/right/top/bottom) inside the actual
  // viewport on both axes.
  await locator.evaluate((el) => {
    el.scrollIntoView({ block: "center", inline: "nearest", behavior: "instant" });
  });
  // Let the instant scroll settle over two frames before measuring.
  await page.evaluate(
    () =>
      new Promise((resolve) =>
        requestAnimationFrame(() => requestAnimationFrame(() => resolve())),
      ),
  );
  const metrics = await locator.evaluate((el) => {
    const rect = el.getBoundingClientRect();
    return {
      left: rect.left,
      right: rect.right,
      top: rect.top,
      bottom: rect.bottom,
      width: rect.width,
      height: rect.height,
      scrollWidth: el.scrollWidth,
      clientWidth: el.clientWidth,
      animationRunning:
        typeof document.getAnimations === "function" &&
        document
          .getAnimations()
          .some((animation) => animation.playState === "running"),
    };
  });
  const viewport = await page.evaluate(() => ({
    width: window.innerWidth,
    height: window.innerHeight,
  }));
  // Retain only this most recent call's bounded numeric geometry for
  // diagnostics, assigned before recordCheck so a failed check still
  // exports it. No element text, ids, or selectors are retained.
  lastControlGeometry = {
    viewportWidth: boundedGeometryNumber(viewport.width, 0, 100000),
    viewportHeight: boundedGeometryNumber(viewport.height, 0, 100000),
    left: boundedGeometryNumber(metrics.left, -100000, 100000),
    right: boundedGeometryNumber(metrics.right, -100000, 100000),
    top: boundedGeometryNumber(metrics.top, -100000, 100000),
    bottom: boundedGeometryNumber(metrics.bottom, -100000, 100000),
    width: boundedGeometryNumber(metrics.width, 0, 100000),
    height: boundedGeometryNumber(metrics.height, 0, 100000),
    clientWidth: boundedGeometryNumber(metrics.clientWidth, 0, 100000),
    scrollWidth: boundedGeometryNumber(metrics.scrollWidth, 0, 100000),
    animationRunning: boundedGeometryNumber(
      metrics.animationRunning ? 1 : 0,
      0,
      1,
    ),
  };
  recordCheck(
    checkId,
    metrics.width > 0 &&
      metrics.height > 0 &&
      metrics.left >= -0.5 &&
      metrics.right <= viewport.width + 0.5 &&
      metrics.top >= -0.5 &&
      metrics.bottom <= viewport.height + 0.5 &&
      metrics.scrollWidth <= metrics.clientWidth + 1,
  );
}

async function measureOverflow(page, viewportId, state) {
  const metrics = await page.evaluate(() => ({
    innerWidth: window.innerWidth,
    docScrollWidth: document.documentElement.scrollWidth,
    bodyScrollWidth: document.body.scrollWidth,
  }));
  const overflowPx = Math.max(
    0,
    metrics.docScrollWidth - metrics.innerWidth,
    metrics.bodyScrollWidth - metrics.innerWidth,
  );
  overflowByState[`${viewportId}:${state}`] = overflowPx;
  recordCheck(`overflow.${viewportId}.${state}`, overflowPx === 0);
}

async function captureState(page, viewport, state) {
  currentStep = state;
  await measureOverflow(page, viewport.id, state);
  const file = `${state}-${viewport.id}.png`;
  await page.screenshot({ path: path.join(OUT_DIR, file), fullPage: true });
  const bytes = fs.statSync(path.join(OUT_DIR, file)).size;
  screenshots.push({ file, state, viewport: viewport.id, width: viewport.width, height: viewport.height, bytes });
}

async function waitForText(page, text, label) {
  return waitFor(async () => {
    const body = await pageText(page);
    return body.includes(text) ? body : null;
  }, label);
}

async function runViewport(browser, viewport) {
  currentViewport = viewport.id;
  const context = await browser.newContext({
    viewport: { width: viewport.width, height: viewport.height },
    isMobile: viewport.isMobile,
    hasTouch: viewport.hasTouch,
  });
  await context.route("**/*", (route) => {
    const url = new URL(route.request().url());
    if (url.hostname === HOST || url.hostname === "localhost") {
      void route.continue();
    } else {
      externalBlocked += 1;
      void route.abort();
    }
  });
  const page = await context.newPage();
  page.on("console", (msg) => {
    if (msg.type() === "error") consoleErrorCount += 1;
  });
  page.on("pageerror", () => {
    pageErrorCount += 1;
  });

  try {
    currentStep = "initial";
    await page.goto(PROOF_URL, { waitUntil: "domcontentloaded" });
    await waitFor(async () => {
      const badge = await page.locator(".conn-badge").textContent().catch(() => "");
      return badge?.includes("Connected") ? badge : null;
    }, "connected-badge");
    await waitFor(async () => {
      const help = await page.locator("#hash-batch-help").textContent().catch(() => "");
      return help?.includes("Default for future batches: off.") ? help : null;
    }, "hash-default-loaded");
    recordCheck(`initial.${viewport.id}.draft-empty`, (await textareaValue(page)) === "");
    recordCheck(
      `initial.${viewport.id}.no-admission-notice`,
      !(await pageText(page)).includes("Initial add attempts could not be confirmed"),
    );
    await captureState(page, viewport, "initial");

    // Submit the one ambiguous line through the real add form. The mock's
    // correlated add throws, so the controller retains an idle notice and
    // keeps the line out of the draft, separate as "unconfirmed".
    currentStep = "ambiguous";
    const addForm = page.locator('section[aria-label="Add downloads"]').locator("form").first();
    const checkButton = page.getByRole("button", {
      name: /^Check status for admission warning 1$/,
    });
    const dismissButton = page.getByRole("button", {
      name: /^Dismiss admission warning 1$/,
    });
    await page.locator("#add-url").fill(SAMPLE.ambiguous);
    await addForm.locator('button[type="submit"]').click();
    await waitForText(
      page,
      "Outcome unclear. Reveal link can show the original request, if available. Status alone does not confirm it was admitted. Check status does not retry, add, or delete anything.",
      "ambiguous-notice",
    );
    await waitForText(page, "1 unconfirmed link kept separately from the editor.", "unconfirmed-note");
    await waitFor(async () => {
      const value = await textareaValue(page);
      return value === "" ? true : null;
    }, "ambiguous-draft-empty");
    recordCheck(
      `ambiguous.${viewport.id}.restore-still-separate`,
      (await page.getByRole("button", { name: "Restore unconfirmed links", exact: true }).count()) ===
        1,
    );
    // Verbatim caveats from the current App.svelte notice group: historical
    // advisories only, never a resend authority on status alone.
    const ambiguousText = await pageText(page);
    recordCheck(
      `ambiguous.${viewport.id}.historical-advisory-caveat`,
      ambiguousText.includes(
        "A matching status record may belong to an earlier attempt; it does not prove this request was admitted, is running, or that its file is safe.",
      ),
    );
    // .admission-meta has text-transform: uppercase in App.svelte, so
    // body.innerText renders "ATTEMPT 1"; assert the exact DOM label
    // through textContent instead (as the .conn-badge checks above and
    // the .batch-status check in assertGenericBatchLink already do). The
    // other caveats are in .add-feedback/.admission-status, and every
    // later checking/intent/committed/inconclusive/dismissal/unavailable
    // status or error also uses .admission-status/.conn-error/
    // .add-feedback — none of those classes has text-transform, so their
    // innerText checks stay exact.
    const admissionMetaText = (
      (await page.locator(".admission-meta").textContent().catch(() => "")) ?? ""
    ).trim();
    recordCheck(
      `ambiguous.${viewport.id}.uncertain-association-caveat`,
      admissionMetaText === "Attempt 1" &&
        ambiguousText.includes("Do not resend based on status alone.") &&
        ambiguousText.includes("Status alone does not confirm it was admitted."),
    );
    recordCheck(
      `ambiguous.${viewport.id}.no-retry-add-delete-caveat`,
      ambiguousText.includes("Checking status never retries, adds, or deletes.") &&
        ambiguousText.includes("Check status does not retry, add, or delete anything."),
    );
    recordCheck(
      `ambiguous.${viewport.id}.separate-restore-only-caveat`,
      ambiguousText.includes(
        "Unconfirmed links remain separate until you explicitly restore them.",
      ),
    );
    // Current truthful copy: the top warning and the idle status both
    // state Reveal link can show the original request only if available
    // (i.e. only if it was stored), and every notice carries the privacy
    // warning above its Reveal link toggle. Both are asserted verbatim;
    // no earlier caveat above was dropped or loosened.
    recordCheck(
      `ambiguous.${viewport.id}.reveal-copy-caveat`,
      ambiguousText.includes(
        "Reveal link can show the original request, if available.",
      ),
    );
    recordCheck(
      `ambiguous.${viewport.id}.reveal-privacy-warning`,
      ambiguousText.includes(REVEAL_PRIVACY_WARNING),
    );
    await assertAmbiguousAbsent(page, `ambiguous.${viewport.id}.no-ambiguous-shown`);
    await assertGenericBatchLink(page, `ambiguous.${viewport.id}.batch-generic-link`);
    let snap = await snapshotProof(page);
    recordCheck(`ambiguous.${viewport.id}.calls-present`, Array.isArray(snap.calls) && snap.admission !== null);
    recordCheck(
      `ambiguous.${viewport.id}.correlated-once`,
      snap.admission.reserve === 1 &&
        snap.admission.addMatched === 1 &&
        snap.admission.addUnmatched === 0 &&
        snap.admission.checkMatched === 0 &&
        snap.admission.releaseMatched === 0 &&
        otherAddCount(snap.calls) === 0 &&
        deleteCount(snap.calls) === 0,
    );
    await captureState(page, viewport, "ambiguous");

    // Checking: arm a held check in the mock, then click the real button.
    // The screenshot is taken while the correlated IPC is still held.
    await page.evaluate(() => window.__VISUAL_PROOF__.control.holdNextCheck());
    let before = await snapshotProof(page);
    await checkButton.click();
    await waitForText(page, "Checking historical status…", "checking-status");
    await waitFor(async () => {
      const held = await proofAdmission(page);
      return held && held.heldChecks === 1 && held.checkMatched === before.admission.checkMatched + 1
        ? held
        : null;
    }, "checking-ipc-held");
    // Screenshot first, while the check IPC is still held (the controller
    // would otherwise time it out after 5s); assertions follow immediately.
    await captureState(page, viewport, "checking");
    recordCheck(
      `checking.${viewport.id}.button-disabled`,
      await checkButton.isDisabled(),
    );
    await assertAmbiguousAbsent(page, `checking.${viewport.id}.no-ambiguous-shown`);
    recordCheck(`checking.${viewport.id}.draft-empty`, (await textareaValue(page)) === "");
    snap = await snapshotProof(page);
    recordStepInvariants("checking", viewport.id, before, snap, { checks: 1 });

    // Intent: release the held check as intent (mock reply only; the real
    // button click above drove the state transition).
    await page.evaluate(() => window.__VISUAL_PROOF__.control.releaseHeldCheck("intent"));
    await waitForText(
      page,
      "Historical advisory: a matching intent record may belong to an earlier attempt. It cannot prove this attempt was admitted; the add result is unclear. Check status does not retry, add, or delete anything.",
      "intent-status",
    );
    await assertAmbiguousAbsent(page, `intent.${viewport.id}.no-ambiguous-shown`);
    recordCheck(`intent.${viewport.id}.draft-empty`, (await textareaValue(page)) === "");
    snap = await snapshotProof(page);
    recordStepInvariants("intent", viewport.id, before, snap, { checks: 1 });
    await captureState(page, viewport, "intent");

    // Committed: arm a committed reply, click Check again.
    await page.evaluate(() => window.__VISUAL_PROOF__.control.setNextCheckStatus("committed"));
    before = await snapshotProof(page);
    await checkButton.click();
    await waitForText(
      page,
      "Historical advisory: a matching committed record may belong to an earlier attempt. It cannot prove this attempt was admitted, is running, or that the file is safe. Check status does not retry, add, or delete anything.",
      "committed-status",
    );
    await assertAmbiguousAbsent(page, `committed.${viewport.id}.no-ambiguous-shown`);
    recordCheck(`committed.${viewport.id}.draft-empty`, (await textareaValue(page)) === "");
    snap = await snapshotProof(page);
    recordStepInvariants("committed", viewport.id, before, snap, { checks: 1 });
    await captureState(page, viewport, "committed");

    // Inconclusive: arm an inconclusive reply, click Check again.
    await page.evaluate(() => window.__VISUAL_PROOF__.control.setNextCheckStatus("inconclusive"));
    before = await snapshotProof(page);
    await checkButton.click();
    await waitForText(
      page,
      "Inconclusive: status cannot be determined. Checking status did not retry, add, or delete anything.",
      "inconclusive-status",
    );
    await assertAmbiguousAbsent(page, `inconclusive.${viewport.id}.no-ambiguous-shown`);
    recordCheck(`inconclusive.${viewport.id}.draft-empty`, (await textareaValue(page)) === "");
    snap = await snapshotProof(page);
    recordStepInvariants("inconclusive", viewport.id, before, snap, { checks: 1 });
    await captureState(page, viewport, "inconclusive");

    // Dismissal failure: arm a throwing release, click the real Dismiss.
    // The notice (and its inconclusive status) must be kept verbatim.
    await page.evaluate(() => window.__VISUAL_PROOF__.control.failNextRelease());
    before = await snapshotProof(page);
    await dismissButton.click();
    await waitForText(
      page,
      "Dismiss could not be confirmed. The notice was kept and nothing was retried, added, or removed; try Dismiss again.",
      "dismiss-failure-error",
    );
    recordCheck(
      `dismissal-failure.${viewport.id}.notice-kept`,
      (await pageText(page)).includes("Inconclusive: status cannot be determined."),
    );
    await assertAmbiguousAbsent(page, `dismissal-failure.${viewport.id}.no-ambiguous-shown`);
    recordCheck(
      `dismissal-failure.${viewport.id}.draft-empty`,
      (await textareaValue(page)) === "",
    );
    snap = await snapshotProof(page);
    recordStepInvariants("dismissal-failure", viewport.id, before, snap, { releases: 1 });
    await captureState(page, viewport, "dismissal-failure");

    // Dismissal timeout: arm a held release, click Dismiss, and let the
    // real controller's own admission IPC timeout fire (5s) while held.
    await page.evaluate(() => window.__VISUAL_PROOF__.control.holdNextRelease());
    before = await snapshotProof(page);
    await dismissButton.click();
    await waitFor(async () => {
      const held = await proofAdmission(page);
      return held && held.heldReleases === 1 ? held : null;
    }, "dismiss-release-held");
    await waitForText(
      page,
      "Dismiss was not confirmed in time. The notice was kept; nothing was retried, added, or removed. Restart the app if Dismiss stays unavailable.",
      "dismiss-timeout-error",
    );
    await assertAmbiguousAbsent(page, `dismissal-timeout.${viewport.id}.no-ambiguous-shown`);
    recordCheck(
      `dismissal-timeout.${viewport.id}.draft-empty`,
      (await textareaValue(page)) === "",
    );
    snap = await snapshotProof(page);
    recordStepInvariants("dismissal-timeout", viewport.id, before, snap, { releases: 1 });
    await captureState(page, viewport, "dismissal-timeout");
    // Settle the late release reply; the controller must ignore it and keep
    // the timeout error (asserted implicitly by the unavailable step).
    await page.evaluate(() => window.__VISUAL_PROOF__.control.releaseHeldRelease());

    // Unavailable after reconnect: real Disconnect, then real
    // "Start bundled daemon". The epoch changes twice, so the retained
    // notice stays unavailable and Check stays disabled with no new IPC.
    before = await snapshotProof(page);
    await page.getByRole("button", { name: "Disconnect", exact: true }).click();
    await waitForText(
      page,
      "Status unavailable after the connection changed. Check status is disabled; Dismiss clears only this local warning.",
      "unavailable-offline",
    );
    recordCheck(
      `unavailable.${viewport.id}.check-disabled-offline`,
      await checkButton.isDisabled(),
    );
    await page.getByRole("button", { name: "Start bundled daemon", exact: true }).click();
    await waitFor(async () => {
      const badge = await page.locator(".conn-badge").textContent().catch(() => "");
      return badge?.includes("Connected") ? badge : null;
    }, "reconnected-badge");
    await waitFor(async () => {
      const help = await page.locator("#hash-batch-help").textContent().catch(() => "");
      return help?.includes("Default for future batches: off.") ? help : null;
    }, "hash-default-reloaded");
    await waitForText(
      page,
      "Status unavailable after the connection changed. Check status is disabled; Dismiss clears only this local warning.",
      "unavailable-after-reconnect",
    );
    recordCheck(
      `unavailable.${viewport.id}.check-disabled`,
      await checkButton.isDisabled(),
    );
    await assertAmbiguousAbsent(page, `unavailable.${viewport.id}.no-ambiguous-shown`);
    recordCheck(`unavailable.${viewport.id}.draft-empty`, (await textareaValue(page)) === "");
    snap = await snapshotProof(page);
    recordStepInvariants("unavailable", viewport.id, before, snap, {});
    await captureState(page, viewport, "unavailable");

    // Dismissed: dismissing the unavailable notice is local-only. No
    // release IPC may be sent to the replacement connection, and the
    // unconfirmed link must remain kept separately (not restored). With
    // the only notice gone, the product's focus fallback is the Add
    // input; observe the real active element, never move focus here.
    before = await snapshotProof(page);
    await dismissButton.click();
    await waitFor(async () => {
      const body = await pageText(page);
      return !body.includes("Initial add attempts could not be confirmed") &&
        !body.includes("A matching status record may belong to an earlier attempt") &&
        body.includes("1 unconfirmed link kept separately from the editor.")
        ? body
        : null;
    }, "dismissed-locally");
    const dismissedFocusId = await waitFor(async () => {
      const activeId = await page.evaluate(() => document.activeElement?.id ?? "");
      return activeId === "add-url" ? activeId : null;
    }, "dismissed-focus-add-input");
    recordCheck(
      `dismissed.${viewport.id}.focus-add-input`,
      dismissedFocusId === "add-url",
    );
    await assertAmbiguousAbsent(page, `dismissed.${viewport.id}.no-ambiguous-shown`);
    recordCheck(`dismissed.${viewport.id}.draft-empty`, (await textareaValue(page)) === "");
    snap = await snapshotProof(page);
    recordStepInvariants("dismissed", viewport.id, before, snap, {});
    await captureState(page, viewport, "dismissed");

    ipcByViewport[viewport.id] = {
      commands: commandCounts(snap.calls),
      addLabels: addLabelCounts(snap.calls),
      admission: {
        reserve: snap.admission.reserve,
        addMatched: snap.admission.addMatched,
        addUnmatched: snap.admission.addUnmatched,
        checkMatched: snap.admission.checkMatched,
        checkUnmatched: snap.admission.checkUnmatched,
        releaseMatched: snap.admission.releaseMatched,
        releaseUnmatched: snap.admission.releaseUnmatched,
      },
    };
  } catch (failure) {
    // No failure screenshot is written: the rendered page may contain
    // forbidden synthetic tokens/ids. Bounded sanitized diagnostics.json
    // (written by main) is the only failure record.
    throw failure;
  } finally {
    // Best-effort: settle any held mock IPC so no promise outlives the page.
    await page
      .evaluate(() => {
        window.__VISUAL_PROOF__?.control.settleAllHeld();
      })
      .catch(() => {});
    await context.close();
  }
}

// CI-only bounded real-App Playwright collision privacy tracer. Fresh page
// per viewport; the only fake is the synthetic Tauri IPC seam. The real add
// form and actual CollisionDialog are driven by real clicks, and the fixture
// returns a valid collision challenge through the correlated-add path. The
// first privacy assertion must fail on the pre-fix baseline at
// collision-privacy.default-hidden (the dialog currently prints both the
// filename and its derived numbered name). After the correction, the canary
// flow verifies explicit Reveal/Hide, reset on a new prompt, Cancel behavior,
// and zero automatic decisions/retries; a separate ordinary filename drives
// the hidden/revealed/hidden-again screenshots.
async function runCollisionPrivacyViewport(browser, viewport) {
  currentViewport = viewport.id;
  const context = await browser.newContext({
    viewport: { width: viewport.width, height: viewport.height },
    isMobile: viewport.isMobile,
    hasTouch: viewport.hasTouch,
  });
  await context.route("**/*", (route) => {
    const url = new URL(route.request().url());
    if (url.hostname === HOST || url.hostname === "localhost") {
      void route.continue();
    } else {
      externalBlocked += 1;
      void route.abort();
    }
  });
  const page = await context.newPage();
  page.on("console", (msg) => {
    if (msg.type() === "error") consoleErrorCount += 1;
  });
  page.on("pageerror", () => {
    pageErrorCount += 1;
  });

  const addForm = page.locator('section[aria-label="Add downloads"]').locator("form").first();
  const collisionDialog = page.locator("dialog.collision-dialog");
  const replaceButton = collisionDialog.getByRole("button", { name: /^Replace$/i });
  const anywaysButton = collisionDialog.getByRole("button", {
    name: /^Download anyway(s)?$/i,
  });
  const cancelButton = collisionDialog.getByRole("button", { name: /^Cancel$/i });
  const waitAddReady = (label) =>
    waitFor(async () => {
      const submit = addForm.locator('button[type="submit"]');
      return (await submit.count()) === 1 &&
        (await submit.isEnabled()) &&
        (await page.locator("#add-url").isEnabled())
        ? true
        : null;
    }, label);
  const submitCollisionAdd = async (enteredUrl, label) => {
    await page.locator("#add-url").fill(enteredUrl);
    await waitAddReady(`${label}-add-ready`);
    const beforeSubmit = await proofAdmission(page);
    await addForm.locator('button[type="submit"]').click();
    await waitForCollisionDialogOpen(page, `${label}-dialog-open`);
    await waitFor(
      async () => {
        const proof = await proofAdmission(page);
        return proof &&
          proof.addMatched === beforeSubmit.addMatched + 1 &&
          proof.releaseMatched === beforeSubmit.releaseMatched + 1 &&
          proof.releaseUnmatched === 0
          ? true
          : null;
      },
      `${label}-collision-cleanup-settled`,
    );
  };
  const clickToggle = async (action, label) => {
    const button = collisionDialog.getByRole("button", {
      name: new RegExp(`^${action}\\b`, "i"),
    });
    await waitFor(async () => ((await button.count()) === 1 ? true : null), `${label}-toggle`);
    const safeLabel = TOGGLE_LABEL_RE.test(label) ? label : "collision-unknown";
    const toggleCheckId = (suffix) =>
      TOGGLE_CHECK_SUFFIXES.has(suffix)
        ? `${safeLabel}.${suffix}`
        : `${safeLabel}.unsupported`;
    const classifyActionError = (error) =>
      error && typeof error === "object" && error.name === "TimeoutError"
        ? "timeout"
        : "other";
    const diagnostics = {
      label: safeLabel,
      geometry: false,
      visible: false,
      enabled: false,
      viewport: false,
      hitTarget: false,
      scroll: "pending",
      click: "pending",
    };
    lastToggleDiagnostics = diagnostics;
    try {
      await button.scrollIntoViewIfNeeded({ timeout: WAIT_TIMEOUT_MS });
      diagnostics.scroll = "ok";
    } catch (error) {
      diagnostics.scroll = classifyActionError(error);
    }
    // Let the instant scroll and any post-fullPage-screenshot viewport
    // restoration settle over two frames before measuring and clicking.
    await page.evaluate(
      () =>
        new Promise((resolve) =>
          requestAnimationFrame(() => requestAnimationFrame(() => resolve())),
        ),
    );
    try {
      const measured = await button.evaluate((el) => {
        const rect = el.getBoundingClientRect();
        const style = getComputedStyle(el);
        const geometry =
          Number.isFinite(rect.left) &&
          Number.isFinite(rect.top) &&
          Number.isFinite(rect.right) &&
          Number.isFinite(rect.bottom) &&
          Number.isFinite(rect.width) &&
          Number.isFinite(rect.height) &&
          rect.width > 0 &&
          rect.height > 0;
        const visible =
          style.display !== "none" &&
          style.visibility !== "hidden" &&
          Number.parseFloat(style.opacity) > 0;
        const enabled =
          !(el instanceof HTMLButtonElement && el.disabled) &&
          el.getAttribute("aria-disabled") !== "true" &&
          !el.hasAttribute("inert") &&
          !el.closest("[inert]");
        const vw = window.innerWidth;
        const vh = window.innerHeight;
        const inWindow =
          rect.left >= -0.5 &&
          rect.top >= -0.5 &&
          rect.right <= vw + 0.5 &&
          rect.bottom <= vh + 0.5;
        const dialog = document.querySelector("dialog.collision-dialog");
        let inDialog = true;
        if (dialog instanceof HTMLElement) {
          const dRect = dialog.getBoundingClientRect();
          const dStyle = getComputedStyle(dialog);
          inDialog =
            dStyle.display !== "none" &&
            dStyle.visibility !== "hidden" &&
            rect.left >= dRect.left - 0.5 &&
            rect.right <= dRect.right + 0.5 &&
            rect.top >= dRect.top - 0.5 &&
            rect.bottom <= dRect.bottom + 0.5;
        }
        const viewport = geometry && inWindow && inDialog;
        const cx = rect.left + rect.width / 2;
        const cy = rect.top + rect.height / 2;
        const hit = viewport ? document.elementFromPoint(cx, cy) : null;
        const hitTarget =
          hit instanceof Node && (hit === el || el.contains(hit));
        return { geometry, visible, enabled, viewport, hitTarget };
      });
      diagnostics.geometry = measured.geometry === true;
      diagnostics.visible = measured.visible === true;
      diagnostics.enabled = measured.enabled === true;
      diagnostics.viewport = measured.viewport === true;
      diagnostics.hitTarget = measured.hitTarget === true;
    } catch {
      // Leave all measured booleans false; fixed check IDs report the state.
    }
    lastToggleDiagnostics = diagnostics;
    recordCheck(toggleCheckId("toggle-geometry"), diagnostics.geometry);
    recordCheck(toggleCheckId("toggle-visible"), diagnostics.visible);
    recordCheck(toggleCheckId("toggle-enabled"), diagnostics.enabled);
    recordCheck(toggleCheckId("toggle-viewport"), diagnostics.viewport);
    recordCheck(toggleCheckId("toggle-hit-target"), diagnostics.hitTarget);
    if (diagnostics.scroll !== "ok") {
      throw new ProofFailure(
        toggleCheckId(`scroll-${diagnostics.scroll}`),
        `toggle scroll ${diagnostics.scroll}`,
      );
    }
    try {
      await button.click({ timeout: WAIT_TIMEOUT_MS });
      diagnostics.click = "ok";
    } catch (error) {
      diagnostics.click = classifyActionError(error);
      lastToggleDiagnostics = diagnostics;
      throw new ProofFailure(
        toggleCheckId(`click-${diagnostics.click}`),
        `toggle click ${diagnostics.click}`,
      );
    }
  };
  const waitCancelledOutcome = (label) =>
    waitFor(async () => {
      const rows = await batchRowTexts(page);
      return rows.length === 1 &&
        rows[0].status === "Cancelled" &&
        rows[0].url === "Link 1"
        ? rows
        : null;
    }, label);

  try {
    currentStep = "collision-privacy";
    await page.goto(PROOF_URL, { waitUntil: "domcontentloaded" });
    await waitFor(async () => {
      const badge = await page.locator(".conn-badge").textContent().catch(() => "");
      return badge?.includes("Connected") ? badge : null;
    }, "collision-connected-badge");
    await waitFor(async () => {
      const help = await page.locator("#hash-batch-help").textContent().catch(() => "");
      return help?.includes("Default for future batches: off.") ? help : null;
    }, "collision-hash-default-loaded");
    recordCheck(
      `collision-privacy.${viewport.id}.connected`,
      ((await page.locator(".conn-badge").textContent().catch(() => "")) ?? "").includes(
        "Connected",
      ),
    );

    await page.evaluate(
      ({ enteredUrl, filename }) => {
        window.__VISUAL_PROOF__.control.enableCollisionScenario({ enteredUrl, filename });
      },
      { enteredUrl: COLLISION_ENTERED_URL, filename: COLLISION_CANARY_FILENAME },
    );
    await submitCollisionAdd(COLLISION_ENTERED_URL, "collision-privacy.initial");
    recordCheck(
      `collision-privacy.${viewport.id}.dialog-open`,
      await collisionDialog.evaluate((dialog) => {
        const rect = dialog.getBoundingClientRect();
        return (
          (dialog.open || dialog.hasAttribute("open")) &&
          rect.width > 0 &&
          rect.height > 0
        );
      }),
    );
    recordCheck(
      `collision-privacy.${viewport.id}.actions-present`,
      (await replaceButton.isVisible()) &&
        (await replaceButton.isEnabled()) &&
        (await anywaysButton.isVisible()) &&
        (await anywaysButton.isEnabled()) &&
        (await cancelButton.isVisible()) &&
        (await cancelButton.isEnabled()),
    );
    const initialSnap = await snapshotProof(page);
    recordCheck(
      `collision-privacy.${viewport.id}.no-decision-before-click`,
      collisionDecisionCount(initialSnap.calls) === 0 &&
        addCount(initialSnap.calls) === 1 &&
        addLabelCounts(initialSnap.calls).collision === 1 &&
        otherAddCount(initialSnap.calls) === 0 &&
        deleteCount(initialSnap.calls) === 0 &&
        commandDeltaCount(initialSnap.calls, initialSnap.calls, (command) =>
          /retry|recover/.test(command),
        ) === 0,
    );
    // Baseline failure point: both the canary filename and its derived
    // numbered-name fragment must be absent before any disclosure.
    const defaultHidden = await valuesAbsentFromDom(page, [
      COLLISION_CANARY_FILENAME,
      COLLISION_CANARY_NUMBERED_NAME,
    ]);
    recordCheck("collision-privacy.default-hidden", defaultHidden);

    // The corrected UI: warning first, explicit Reveal/Hide around exact text.
    const preRevealWarning = await collisionDialogWarningAndToggle(page);
    recordCheck(
      `collision-privacy.${viewport.id}.warning-before-reveal`,
      preRevealWarning.warning,
    );
    recordCheck(
      `collision-privacy.${viewport.id}.reveal-control`,
      typeof preRevealWarning.action === "string" &&
        /^Reveal\b/i.test(preRevealWarning.action.trim()),
    );
    const beforeReveal = await snapshotProof(page);
    await clickToggle("Reveal", "collision-privacy.reveal");
    await waitForExactVisibleDialogText(
      page,
      COLLISION_CANARY_FILENAME,
      "collision-privacy-revealed-exact",
    );
    const shownWarning = await collisionDialogWarningAndToggle(page);
    const shownDialogText = await collisionDialog.evaluate((dialog) => dialog.innerText ?? "");
    recordCheck(
      `collision-privacy.${viewport.id}.revealed-after-warning`,
      shownWarning.warning &&
        shownDialogText.includes(COLLISION_CANARY_FILENAME) &&
        typeof shownWarning.action === "string" &&
        /^Hide\b/i.test(shownWarning.action.trim()),
    );
    const afterReveal = await snapshotProof(page);
    recordCollisionStep(
      "collision-privacy-reveal",
      viewport.id,
      beforeReveal,
      afterReveal,
      { noIpc: true },
    );

    const beforeHide = afterReveal;
    await clickToggle("Hide", "collision-privacy.hide");
    await waitFor(
      async () =>
        (await valuesAbsentFromDom(page, [
          COLLISION_CANARY_FILENAME,
          COLLISION_CANARY_NUMBERED_NAME,
        ]))
          ? true
          : null,
      "collision-privacy-hidden-again",
    );
    recordCheck(
      `collision-privacy.${viewport.id}.hide-removes-from-dom`,
      await valuesAbsentFromDom(page, [
        COLLISION_CANARY_FILENAME,
        COLLISION_CANARY_NUMBERED_NAME,
      ]),
    );
    const afterHide = await snapshotProof(page);
    recordCollisionStep(
      "collision-privacy-hide",
      viewport.id,
      beforeHide,
      afterHide,
      { noIpc: true },
    );

    // Reveal once more, then Cancel while disclosed: a new prompt must open
    // hidden again and Cancel must still be the one explicit cancel decision.
    await clickToggle("Reveal", "collision-privacy.reveal-before-cancel");
    await waitForExactVisibleDialogText(
      page,
      COLLISION_CANARY_FILENAME,
      "collision-privacy-revealed-before-cancel",
    );
    const beforeCancel = await snapshotProof(page);
    await cancelButton.click();
    await waitForCollisionDialogClosed(page, "collision-privacy-cancel-closed");
    await waitCancelledOutcome("collision-privacy-cancel-outcome");
    const afterCancel = await snapshotProof(page);
    recordCollisionStep(
      "collision-privacy-cancel",
      viewport.id,
      beforeCancel,
      afterCancel,
      { cancel: 1 },
    );
    const cancelledText = await pageText(page);
    recordCheck(
      `collision-privacy.${viewport.id}.cancel-preserves-behavior`,
      cancelledText.includes(
        "Cancelled at the destination collision prompt. Nothing was queued or replaced.",
      ) &&
        collisionActionCounts(afterCancel.calls).cancel === 1 &&
        collisionActionCounts(afterCancel.calls).replace === 0 &&
        collisionActionCounts(afterCancel.calls).download_anyway === 0,
    );

    const beforeReset = afterCancel;
    await submitCollisionAdd(COLLISION_ENTERED_URL, "collision-privacy.reset");
    const resetHidden = await valuesAbsentFromDom(page, [
      COLLISION_CANARY_FILENAME,
      COLLISION_CANARY_NUMBERED_NAME,
    ]);
    recordCheck(`collision-privacy.${viewport.id}.new-prompt-resets-hidden`, resetHidden);
    const resetSnap = await snapshotProof(page);
    recordCheck(
      `collision-privacy.${viewport.id}.reset-no-auto-decision`,
      collisionDecisionCount(resetSnap.calls) ===
        collisionDecisionCount(beforeReset.calls) &&
        addCount(resetSnap.calls) === addCount(beforeReset.calls) + 1,
    );
    const beforeResetCancel = resetSnap;
    await cancelButton.click();
    await waitForCollisionDialogClosed(page, "collision-privacy-reset-cancel-closed");
    await waitCancelledOutcome("collision-privacy-reset-cancel-outcome");
    const afterResetCancel = await snapshotProof(page);
    recordCollisionStep(
      "collision-privacy-reset-cancel",
      viewport.id,
      beforeResetCancel,
      afterResetCancel,
      { cancel: 1 },
    );

    // Separate ordinary filename sample-archive.zip for the three visible
    // proof states; every screenshot is guarded by the existing no-secret
    // check immediately before capture.
    await page.evaluate(
      ({ enteredUrl, filename }) => {
        window.__VISUAL_PROOF__.control.enableCollisionScenario({ enteredUrl, filename });
      },
      { enteredUrl: COLLISION_ORDINARY_ENTERED_URL, filename: COLLISION_ORDINARY_FILENAME },
    );
    await submitCollisionAdd(COLLISION_ORDINARY_ENTERED_URL, "collision-ordinary");
    const ordinaryHidden = await valuesAbsentFromDom(page, [
      COLLISION_ORDINARY_FILENAME,
      COLLISION_ORDINARY_NUMBERED_NAME,
    ]);
    recordCheck(
      `collision-hidden.${viewport.id}.filename-absent`,
      ordinaryHidden,
    );
    recordCheck(
      `collision-hidden.${viewport.id}.actions-present`,
      (await replaceButton.isVisible()) &&
        (await anywaysButton.isVisible()) &&
        (await cancelButton.isVisible()),
    );
    const ordinaryInitialSnap = await snapshotProof(page);
    recordCheck(
      `collision-hidden.${viewport.id}.no-decision-before-click`,
      collisionDecisionCount(ordinaryInitialSnap.calls) ===
        collisionDecisionCount(afterResetCancel.calls),
    );
    await assertRetireSecretsAbsent(
      page,
      `collision-hidden.${viewport.id}.no-synthetic-secrets`,
    );
    await captureState(page, viewport, "collision-hidden");

    const beforeOrdinaryReveal = await snapshotProof(page);
    await clickToggle("Reveal", "collision-hidden.reveal");
    currentStep = "collision-revealed-exact-visible-wait";
    await waitForExactVisibleDialogText(
      page,
      COLLISION_ORDINARY_FILENAME,
      "collision-revealed-exact",
    );
    currentStep = "collision-revealed-warning-lookup";
    const ordinaryShown = await collisionDialogWarningAndToggle(page);
    currentStep = "collision-revealed-dialog-text-evaluate";
    recordCheck(
      `collision-revealed.${viewport.id}.exact-filename-after-warning`,
      ordinaryShown.warning &&
        (await collisionDialog.evaluate(
          (dialog, filename) => (dialog.innerText ?? "").includes(filename),
          COLLISION_ORDINARY_FILENAME,
        )),
    );
    currentStep = "collision-revealed-snapshot";
    const afterOrdinaryReveal = await snapshotProof(page);
    currentStep = "collision-revealed-no-ipc-check";
    recordCollisionStep(
      "collision-revealed",
      viewport.id,
      beforeOrdinaryReveal,
      afterOrdinaryReveal,
      { noIpc: true },
    );
    currentStep = "collision-revealed-secret-scan";
    await assertRetireSecretsAbsent(
      page,
      `collision-revealed.${viewport.id}.no-synthetic-secrets`,
    );
    currentStep = "collision-revealed-capture";
    await captureState(page, viewport, "collision-revealed");

    const beforeOrdinaryHide = afterOrdinaryReveal;
    await clickToggle("Hide", "collision-hidden-again.hide");
    await waitFor(
      async () =>
        (await valuesAbsentFromDom(page, [
          COLLISION_ORDINARY_FILENAME,
          COLLISION_ORDINARY_NUMBERED_NAME,
        ]))
          ? true
          : null,
      "collision-hidden-again-absent",
    );
    const afterOrdinaryHide = await snapshotProof(page);
    recordCollisionStep(
      "collision-hidden-again",
      viewport.id,
      beforeOrdinaryHide,
      afterOrdinaryHide,
      { noIpc: true },
    );
    recordCheck(
      `collision-hidden-again.${viewport.id}.hidden-again-dom-clean`,
      await valuesAbsentFromDom(page, [
        COLLISION_ORDINARY_FILENAME,
        COLLISION_ORDINARY_NUMBERED_NAME,
      ]),
    );
    await assertRetireSecretsAbsent(
      page,
      `collision-hidden-again.${viewport.id}.no-synthetic-secrets`,
    );
    await captureState(page, viewport, "collision-hidden-again");

    const beforeFinalCancel = afterOrdinaryHide;
    await cancelButton.click();
    await waitForCollisionDialogClosed(page, "collision-final-cancel-closed");
    await waitCancelledOutcome("collision-final-cancel-outcome");
    const afterFinalCancel = await snapshotProof(page);
    recordCollisionStep(
      "collision-final-cancel",
      viewport.id,
      beforeFinalCancel,
      afterFinalCancel,
      { cancel: 1 },
    );
  } catch (failure) {
    throw failure;
  } finally {
    await page
      .evaluate(() => {
        window.__VISUAL_PROOF__?.control.settleAllHeld();
      })
      .catch(() => {});
    await context.close();
  }
}

// Independent selected-record removal tracer: one fresh page/context per
// viewport, synthetic IPC fixture only. Real Refresh loads the eligible
// two-row fixture; real checkbox clicks create the selection, the selected
// Pause control is the live positive setup control, and the selected-record
// Remove action must be enabled. Before selection it also captures
// queue-guidance-compact (both native guidance disclosures closed, short
// lines visible, long caveats hidden); after selected-remove-ready and
// before confirmation it keyboard-opens the selected guidance details,
// clicks open the bulk guidance details, captures queue-guidance-expanded,
// then closes both with real controls. On phone390 it additionally sweeps
// horizontal overflow at 320/375/414/768px via setViewportSize +
// measureOverflow, restoring the original viewport afterwards. Captures
// selected-remove-ready and selected-remove-confirm (each guarded by the
// synthetic-secret absence check immediately before captureState), then
// cancels the real confirmation and asserts it is gone with zero
// retire/delete/purge calls.
async function runSelectedRemovalTracer(browser, viewport) {
  currentViewport = viewport.id;
  const context = await browser.newContext({
    viewport: { width: viewport.width, height: viewport.height },
    isMobile: viewport.isMobile,
    hasTouch: viewport.hasTouch,
  });
  await context.route("**/*", (route) => {
    const url = new URL(route.request().url());
    if (url.hostname === HOST || url.hostname === "localhost") {
      void route.continue();
    } else {
      externalBlocked += 1;
      void route.abort();
    }
  });
  const page = await context.newPage();
  page.on("console", (msg) => {
    if (msg.type() === "error") consoleErrorCount += 1;
  });
  page.on("pageerror", () => {
    pageErrorCount += 1;
  });

  const chosenCheckbox = page.getByRole("checkbox", {
    name: `Select ${CHOSEN_QUEUE_ROW?.name ?? ""} for bulk action`,
  });
  const otherCheckbox = page.getByRole("checkbox", {
    name: `Select ${OTHER_QUEUE_ROW?.name ?? ""} for bulk action`,
  });
  const selectedPauseButton = page.getByRole("button", {
    name: /^Pause 2 visible selected downloads$/,
  });
  const selectedRemoveButton = page
    .getByRole("group", { name: "Apply to the selected downloads", exact: true })
    .getByRole("button", { name: /^Remove 2 selected downloads(?: |$)/ });
  const cancelRemoveButton = page
    .locator(".selected-remove-confirm")
    .getByRole("button", { name: /^Cancel$/i });
  // Native guidance disclosures (real <details>/<summary> in QueueScreen).
  // Locators only observe/click/focus/press; open state is read from the
  // rendered element, never set from this script.
  const selectDetails = page.locator(".select-details");
  const selectSummary = page.locator(".select-details > summary");
  const bulkDetails = page.locator(".bulk-action-details");
  const bulkSummary = page.locator(".bulk-action-details > summary");
  const selectedActionsHelp = page.locator("#selected-actions-help");
  const bulkActionsHelp = page.locator("#bulk-actions-help");
  const selectedPauseHelp = page.locator("#selected-pause-help");
  const selectedRemoveHelp = page.locator("#selected-remove-help");
  const selectActionsUnavailable = page.locator("#select-actions-unavailable");
  const bulkActionsDetailsHelp = page.locator("#bulk-actions-details-help");
  const isDetailsOpen = (selector) =>
    page.evaluate((sel) => {
      const el = document.querySelector(sel);
      return el instanceof HTMLDetailsElement ? el.open : false;
    }, selector);
  const waitDetailsOpen = (selector, open, label) =>
    waitFor(async () => ((await isDetailsOpen(selector)) === open ? true : null), label);
  const settleViewportFrames = () =>
    page.evaluate(
      () =>
        new Promise((resolve) =>
          requestAnimationFrame(() => requestAnimationFrame(() => resolve())),
        ),
    );
  // Phone-only horizontal-overflow sweep at real resized viewports. Uses
  // the existing measureOverflow (records overflow.<viewport>.<state>)
  // and always restores the page's original viewport afterwards, even
  // when a measurement fails the proof — the outer finally then closes
  // the context. No screenshot is taken at a swept width.
  const measureGuidanceOverflowWidths = async (statePrefix) => {
    if (viewport.id !== "phone390") return;
    const original = { width: viewport.width, height: viewport.height };
    try {
      for (const width of [320, 375, 414, 768]) {
        await page.setViewportSize({ width, height: original.height });
        await settleViewportFrames();
        await measureOverflow(page, viewport.id, `${statePrefix}-${width}`);
      }
    } finally {
      await page.setViewportSize(original).catch(() => {});
      await settleViewportFrames().catch(() => {});
    }
  };

  try {
    currentStep = "selected-removal";
    await page.goto(PROOF_URL, { waitUntil: "domcontentloaded" });
    await waitFor(async () => {
      const badge = await page.locator(".conn-badge").textContent().catch(() => "");
      return badge?.includes("Connected") ? badge : null;
    }, "selected-removal-connected-badge");
    await waitFor(async () => {
      const help = await page.locator("#hash-batch-help").textContent().catch(() => "");
      return help?.includes("Default for future batches: off.") ? help : null;
    }, "selected-removal-hash-default-loaded");
    const chosenId = CHOSEN_QUEUE_ROW?.id ?? "";
    const otherId = OTHER_QUEUE_ROW?.id ?? "";
    const chosenIncarnation = CHOSEN_QUEUE_ROW?.incarnation ?? "";
    const otherIncarnation = OTHER_QUEUE_ROW?.incarnation ?? "";
    recordCheck(
      `selected-removal.${viewport.id}.fixture-two-eligible-records`,
      QUEUE_ROWS.length === 2 &&
        chosenId.length > 0 &&
        otherId.length > 0 &&
        chosenId !== otherId &&
        RECORD_INCARNATION_RE.test(chosenIncarnation) &&
        RECORD_INCARNATION_RE.test(otherIncarnation) &&
        chosenIncarnation !== otherIncarnation,
    );
    // Arm the eligible two-row fixture with valid incarnations, then bring it
    // into the real UI through Refresh.
    await page.evaluate(() => window.__VISUAL_PROOF__.control.enableRetireScenario());
    await page.getByRole("button", { name: "Refresh", exact: true }).click();
    await waitFor(
      async () =>
        (await chosenCheckbox.count()) === 1 && (await otherCheckbox.count()) === 1
          ? true
          : null,
      "selected-removal-two-fixture-rows",
    );
    const beforeSelection = await snapshotProof(page);
    // Compact guidance (before any checkbox selection): connected fixture
    // rows are rendered, both native disclosures must be closed, both
    // short lines visible, and every long caveat paragraph hidden (both
    // by Playwright visibility and by absence from visible innerText).
    currentStep = "queue-guidance-compact";
    await waitFor(
      async () =>
        (await selectDetails.count()) === 1 &&
        (await bulkDetails.count()) === 1 &&
        (await selectSummary.count()) === 1 &&
        (await bulkSummary.count()) === 1
          ? true
          : null,
      "queue-guidance-compact-details-present",
    );
    recordCheck(
      `queue-guidance-compact.${viewport.id}.select-details-closed`,
      !(await isDetailsOpen(".select-details")),
    );
    recordCheck(
      `queue-guidance-compact.${viewport.id}.bulk-details-closed`,
      !(await isDetailsOpen(".bulk-action-details")),
    );
    recordCheck(
      `queue-guidance-compact.${viewport.id}.summaries-visible`,
      (await selectSummary.isVisible()) &&
        (((await selectSummary.textContent().catch(() => "")) ?? "").trim() ===
          "Action details") &&
        (await bulkSummary.isVisible()) &&
        (((await bulkSummary.textContent().catch(() => "")) ?? "").trim() ===
          "Queue action details"),
    );
    recordCheck(
      `queue-guidance-compact.${viewport.id}.short-lines-visible`,
      (await selectedActionsHelp.isVisible()) &&
        (((await selectedActionsHelp.textContent().catch(() => "")) ?? "").trim() ===
          QUEUE_GUIDANCE_SELECT_SHORT) &&
        (await bulkActionsHelp.isVisible()) &&
        (((await bulkActionsHelp.textContent().catch(() => "")) ?? "").trim() ===
          QUEUE_GUIDANCE_BULK_SHORT),
    );
    const compactText = await pageText(page);
    recordCheck(
      `queue-guidance-compact.${viewport.id}.long-paragraphs-hidden`,
      !(await selectedPauseHelp.isVisible()) &&
        !(await selectedRemoveHelp.isVisible()) &&
        !(await selectActionsUnavailable.isVisible()) &&
        !(await bulkActionsDetailsHelp.isVisible()) &&
        !compactText.includes(QUEUE_GUIDANCE_SELECT_PAUSE_SNIPPET) &&
        !compactText.includes(QUEUE_GUIDANCE_SELECT_REMOVE_SNIPPET) &&
        !compactText.includes(QUEUE_GUIDANCE_BULK_SNIPPET),
    );
    await assertRetireSecretsAbsent(
      page,
      `queue-guidance-compact.${viewport.id}.no-synthetic-secrets`,
    );
    await captureState(page, viewport, "queue-guidance-compact");
    // Phone390 only: horizontal overflow at 320/375/414/768px in this
    // compact state, via real page.setViewportSize + measureOverflow;
    // the helper restores the original viewport before selection below.
    await measureGuidanceOverflowWidths("queue-guidance-compact");
    await chosenCheckbox.check();
    await otherCheckbox.check();
    await waitForText(page, "2 selected", "selected-removal-two-selected");
    recordCheck(
      `selected-removal.${viewport.id}.both-checked-count`,
      (await chosenCheckbox.isChecked()) &&
        (await otherCheckbox.isChecked()) &&
        ((await page.locator(".select-count").textContent().catch(() => "")) ?? "").trim() ===
          "2 selected",
    );
    recordCheck(
      `selected-removal.${viewport.id}.pause-enabled-control`,
      await selectedPauseButton.isEnabled(),
    );
    await waitFor(
      async () => ((await selectedRemoveButton.count()) === 1 ? true : null),
      "selected-removal-remove-control-visible",
    );
    recordCheck(
      `selected-removal.${viewport.id}.remove-visible`,
      await selectedRemoveButton.isVisible(),
    );
    const afterSelection = await snapshotProof(page);
    recordCheck(
      `selected-removal.${viewport.id}.no-retire-delete-purge`,
      afterSelection.calls.filter((call) =>
        /retire|delete|remove|purge/.test(call.command),
      ).length === 0 &&
        commandDeltaCount(
          beforeSelection.calls,
          afterSelection.calls,
          (command) => /retire|delete|remove|purge/.test(command),
        ) === 0,
    );
    recordCheck(
      `selected-removal.${viewport.id}.remove-enabled`,
      await selectedRemoveButton.isEnabled(),
    );
    // Ready screenshot: the synthetic-secret absence check runs immediately
    // before captureState, never after.
    await assertRetireSecretsAbsent(
      page,
      `selected-remove-ready.${viewport.id}.no-synthetic-secrets`,
    );
    await captureState(page, viewport, "selected-remove-ready");

    // Expanded guidance (after ready capture, before confirmation): focus
    // the selected Action details summary and toggle it with a real Enter
    // key press, then click the bulk Queue action details summary. Both
    // must open with their caveat paragraphs visible. Toggling is local
    // UI only — no retire/delete/remove/purge IPC may be sent. Both
    // disclosures are then closed again with real controls before the
    // existing confirmation flow, which is otherwise unchanged.
    currentStep = "queue-guidance-expanded";
    const beforeGuidanceToggle = await snapshotProof(page);
    await selectSummary.focus();
    await selectSummary.press("Enter");
    await waitDetailsOpen(
      ".select-details",
      true,
      "queue-guidance-expanded-select-open",
    );
    const selectExpandedText = await pageText(page);
    recordCheck(
      `queue-guidance-expanded.${viewport.id}.select-open-caveats-visible`,
      (await isDetailsOpen(".select-details")) &&
        (await selectedPauseHelp.isVisible()) &&
        (((await selectedPauseHelp.textContent().catch(() => "")) ?? "").includes(
          QUEUE_GUIDANCE_SELECT_PAUSE_SNIPPET,
        )) &&
        (await selectedRemoveHelp.isVisible()) &&
        (((await selectedRemoveHelp.textContent().catch(() => "")) ?? "").includes(
          QUEUE_GUIDANCE_SELECT_REMOVE_SNIPPET,
        )) &&
        (await selectActionsUnavailable.isVisible()) &&
        (((await selectActionsUnavailable.textContent().catch(() => "")) ??
          "").includes(QUEUE_GUIDANCE_SELECT_STOP_SNIPPET)) &&
        selectExpandedText.includes(QUEUE_GUIDANCE_SELECT_PAUSE_SNIPPET) &&
        selectExpandedText.includes(QUEUE_GUIDANCE_SELECT_REMOVE_SNIPPET),
    );
    await bulkSummary.click();
    await waitDetailsOpen(
      ".bulk-action-details",
      true,
      "queue-guidance-expanded-bulk-open",
    );
    const bulkExpandedText = await pageText(page);
    recordCheck(
      `queue-guidance-expanded.${viewport.id}.bulk-open-caveats-visible`,
      (await isDetailsOpen(".select-details")) &&
        (await isDetailsOpen(".bulk-action-details")) &&
        (await bulkActionsDetailsHelp.isVisible()) &&
        (((await bulkActionsDetailsHelp.textContent().catch(() => "")) ?? "").includes(
          QUEUE_GUIDANCE_BULK_SNIPPET,
        )) &&
        bulkExpandedText.includes(QUEUE_GUIDANCE_BULK_SNIPPET),
    );
    await assertRetireSecretsAbsent(
      page,
      `queue-guidance-expanded.${viewport.id}.no-synthetic-secrets`,
    );
    await captureState(page, viewport, "queue-guidance-expanded");
    // Phone390 only: horizontal overflow at 320/375/414/768px while both
    // disclosures are expanded; restores the original viewport before the
    // close assertions and the remaining confirmation/cancel flow.
    await measureGuidanceOverflowWidths("queue-guidance-expanded");
    await selectSummary.focus();
    await selectSummary.press("Enter");
    await waitDetailsOpen(
      ".select-details",
      false,
      "queue-guidance-expanded-select-closed",
    );
    await bulkSummary.click();
    await waitDetailsOpen(
      ".bulk-action-details",
      false,
      "queue-guidance-expanded-bulk-closed",
    );
    recordCheck(
      `queue-guidance-expanded.${viewport.id}.closed-after-expanded`,
      !(await isDetailsOpen(".select-details")) &&
        !(await isDetailsOpen(".bulk-action-details")) &&
        !(await selectedPauseHelp.isVisible()) &&
        !(await selectedRemoveHelp.isVisible()) &&
        !(await bulkActionsDetailsHelp.isVisible()),
    );
    const afterGuidanceToggle = await snapshotProof(page);
    recordCheck(
      `queue-guidance-expanded.${viewport.id}.toggle-no-retire-delete-purge`,
      afterGuidanceToggle.calls.filter((call) =>
        /retire|delete|remove|purge/.test(call.command),
      ).length === 0 &&
        commandDeltaCount(
          beforeGuidanceToggle.calls,
          afterGuidanceToggle.calls,
          (command) => /retire|delete|remove|purge/.test(command),
        ) === 0,
    );

    // Confirm: click the real selected Remove button and verify the visible
    // explicit confirmation says downloaded files are kept and names count
    // 2. The confirmation text is read strictly from the
    // .selected-remove-confirm region; the permanent selected-remove help
    // outside that region is never used as confirmation text. No DOM state
    // is faked.
    currentStep = "selected-remove-confirm";
    const beforeRemove = await snapshotProof(page);
    await selectedRemoveButton.click();
    await waitFor(
      async () => ((await cancelRemoveButton.count()) === 1 ? true : null),
      "selected-remove-confirm-cancel-visible",
    );
    const selectedRemoveConfirmText = async () => {
      const region = page.locator(".selected-remove-confirm");
      if ((await region.count()) === 1) {
        return ((await region.textContent().catch(() => "")) ?? "");
      }
      return "";
    };
    await waitFor(async () => {
      const text = await selectedRemoveConfirmText();
      return /downloaded files?[^.]*kept/i.test(text) && /\b2\b/.test(text) ? text : null;
    }, "selected-remove-confirm-files-kept-count-2");
    const confirmText = await selectedRemoveConfirmText();
    recordCheck(
      `selected-remove-confirm.${viewport.id}.downloaded-files-kept-count-2`,
      /downloaded files?[^.]*kept/i.test(confirmText) &&
        /\b2\b/.test(confirmText) &&
        (await cancelRemoveButton.count()) === 1 &&
        (await cancelRemoveButton.isVisible()) &&
        !(await cancelRemoveButton.isDisabled()),
    );
    await assertRetireSecretsAbsent(
      page,
      `selected-remove-confirm.${viewport.id}.no-synthetic-secrets`,
    );
    await captureState(page, viewport, "selected-remove-confirm");

    // Cancel: click the actual Cancel button; the .selected-remove-confirm
    // region and its Cancel button must be gone (the permanent
    // selected-remove help outside the region may still say downloaded
    // files are kept and is not asserted absent) and no
    // retire/delete/purge call may have been sent.
    await cancelRemoveButton.click();
    await waitFor(async () => {
      if ((await cancelRemoveButton.count()) !== 0) return null;
      return (await page.locator(".selected-remove-confirm").count()) === 0
        ? true
        : null;
    }, "selected-remove-confirm-cancelled");
    const afterCancel = await snapshotProof(page);
    recordCheck(
      `selected-remove-confirm.${viewport.id}.cancelled-confirmation-gone`,
      (await cancelRemoveButton.count()) === 0 &&
        (await page.locator(".selected-remove-confirm").count()) === 0,
    );
    recordCheck(
      `selected-remove-confirm.${viewport.id}.cancelled-no-retire-delete-purge`,
      afterCancel.calls.filter((call) =>
        /retire|delete|remove|purge/.test(call.command),
      ).length === 0 &&
        commandDeltaCount(
          beforeRemove.calls,
          afterCancel.calls,
          (command) => /retire|delete|remove|purge/.test(command),
        ) === 0,
    );
  } catch (failure) {
    // No failure screenshot is written: the ready/confirm captures above
    // run only after their synthetic-secret absence checks pass, and the
    // outer handler writes only the bounded sanitized diagnostics.json
    // and manifest.json failure records.
    throw failure;
  } finally {
    // Best-effort: settle any held mock IPC so no promise outlives the page.
    await page
      .evaluate(() => {
        window.__VISUAL_PROOF__?.control.settleAllHeld();
      })
      .catch(() => {});
    await context.close();
  }
}

// Independent selected-removal outcome scenario: fresh pages (own mock
// state) per sub-run and viewport, same real App/QueueScreen/controller and
// the fixture's existing selected mode only. Every visible state is reached
// by clicking real Refresh/checkboxes/Remove/Confirm/Disconnect/Start
// buttons; control only arms the fixture for the next real click
// (enableSelectedRetireScenario / holdNextRetire / releaseHeldRetire /
// setSelectedRetireOutcomes). No DOM state is faked and the
// ready/confirm tracer above is unchanged.
async function runSelectedRemovalOutcomes(browser, viewport) {
  currentViewport = viewport.id;

  const openFreshSelectedPage = async () => {
    const context = await browser.newContext({
      viewport: { width: viewport.width, height: viewport.height },
      isMobile: viewport.isMobile,
      hasTouch: viewport.hasTouch,
    });
    await context.route("**/*", (route) => {
      const url = new URL(route.request().url());
      if (url.hostname === HOST || url.hostname === "localhost") {
        void route.continue();
      } else {
        externalBlocked += 1;
        void route.abort();
      }
    });
    const page = await context.newPage();
    page.on("console", (msg) => {
      if (msg.type() === "error") consoleErrorCount += 1;
    });
    page.on("pageerror", () => {
      pageErrorCount += 1;
    });
    const loc = {
      chosenCheckbox: page.getByRole("checkbox", {
        name: `Select ${CHOSEN_QUEUE_ROW?.name ?? ""} for bulk action`,
      }),
      otherCheckbox: page.getByRole("checkbox", {
        name: `Select ${OTHER_QUEUE_ROW?.name ?? ""} for bulk action`,
      }),
      selectedRemoveButton: page
        .getByRole("group", { name: "Apply to the selected downloads", exact: true })
        .getByRole("button", { name: /^Remove 2 selected downloads(?: |$)/ }),
      selectedConfirmButton: page
        .locator(".selected-remove-confirm")
        .getByRole("button", { name: /^Confirm remove 2$/ }),
      selectedCancelButton: page
        .locator(".selected-remove-confirm")
        .getByRole("button", { name: /^Cancel$/i }),
    };
    return { context, page, loc };
  };

  const settleAndClose = async (page, context) => {
    await page
      .evaluate(() => {
        window.__VISUAL_PROOF__?.control.settleAllHeld();
      })
      .catch(() => {});
    await context.close().catch(() => {});
  };

  const selectedResultsText = (page) =>
    page.evaluate(
      () => document.querySelector(".selected-retire-results")?.textContent ?? "",
    );

  const waitSelectedResults = (page, snippets, label) =>
    waitFor(async () => {
      const text = await selectedResultsText(page);
      return snippets.every((snippet) => text.includes(snippet)) ? text : null;
    }, label);

  const waitHeldRetires = (page, count, label) =>
    waitFor(async () => {
      const held = await proofRetire(page);
      return held && held.heldRetires === count ? held : null;
    }, label);

  const onlyChosenRetireOnce = (calls) => {
    const labels = retireLabelCounts(calls);
    return (
      retireInvocationCount(calls) === 1 &&
      labels.chosen === 1 &&
      labels.other === 0 &&
      labels["stale-token"] === 0 &&
      labels["stale-epoch"] === 0 &&
      labels.unsupported === 0 &&
      labels.malformed === 0 &&
      labels.missing === 0 &&
      labels.unknown === 0
    );
  };

  const waitOneChosenRetire = (page, label) =>
    waitFor(async () => {
      const snap = await snapshotProof(page);
      return onlyChosenRetireOnce(snap.calls) ? snap : null;
    }, label);

  const noDeletePurge = (calls) =>
    calls.filter((call) => /delete|purge/.test(call.command)).length === 0;

  const gotoConnectedSelected = async (page, label) => {
    await page.goto(PROOF_URL, { waitUntil: "domcontentloaded" });
    await waitFor(async () => {
      const badge = await page.locator(".conn-badge").textContent().catch(() => "");
      return badge?.includes("Connected") ? badge : null;
    }, `${label}-connected-badge`);
    await waitFor(async () => {
      const help = await page.locator("#hash-batch-help").textContent().catch(() => "");
      return help?.includes("Default for future batches: off.") ? help : null;
    }, `${label}-hash-default-loaded`);
  };

  const setupTwoSelected = async (page, loc, label) => {
    await page.evaluate(() => window.__VISUAL_PROOF__.control.enableSelectedRetireScenario());
    await page.getByRole("button", { name: "Refresh", exact: true }).click();
    await waitFor(
      async () =>
        (await loc.chosenCheckbox.count()) === 1 && (await loc.otherCheckbox.count()) === 1
          ? true
          : null,
      `${label}-two-rows`,
    );
    await loc.chosenCheckbox.check();
    await loc.otherCheckbox.check();
    await waitForText(page, "2 selected", `${label}-two-selected`);
    await waitFor(
      async () => ((await loc.selectedRemoveButton.count()) === 1 ? true : null),
      `${label}-remove-visible`,
    );
    recordCheck(
      `${label}.${viewport.id}.setup-two-selected-remove-enabled`,
      (await loc.chosenCheckbox.isChecked()) &&
        (await loc.otherCheckbox.isChecked()) &&
        (await loc.selectedRemoveButton.isEnabled()),
    );
  };

  const openSelectedConfirm = async (page, loc, label) => {
    await loc.selectedRemoveButton.click();
    await waitFor(
      async () => ((await loc.selectedCancelButton.count()) === 1 ? true : null),
      `${label}-confirm-cancel-visible`,
    );
    await waitFor(
      async () => ((await loc.selectedConfirmButton.count()) === 1 ? true : null),
      `${label}-confirm-visible`,
    );
  };

  // Requesting -> unconfirmed (one fresh page): hold the first selected
  // retire IPC, capture while held, then release it as ambiguous and
  // capture the ordinal Unconfirmed / Not attempted result.
  {
    const { context, page, loc } = await openFreshSelectedPage();
    try {
      currentStep = "selected-remove-requesting";
      await gotoConnectedSelected(page, "selected-remove-requesting");
      await setupTwoSelected(page, loc, "selected-remove-requesting");
      const before = await snapshotProof(page);
      await openSelectedConfirm(page, loc, "selected-remove-requesting");
      await page.evaluate(() => window.__VISUAL_PROOF__.control.holdNextRetire());
      await loc.selectedConfirmButton.click();
      await waitOneChosenRetire(page, "selected-remove-requesting-one-chosen-ipc");
      await waitHeldRetires(page, 1, "selected-remove-requesting-held");
      await waitSelectedResults(
        page,
        [
          "Sending removal requests for 2 captured records.",
          `Request 1 — ${SELECTED_REMOVE_REQUESTING_LABEL}`,
          `Request 2 — ${SELECTED_REMOVE_NOT_ATTEMPTED_LABEL}`,
        ],
        "selected-remove-requesting-status",
      );
      const heldSnap = await snapshotProof(page);
      recordCheck(
        `selected-remove-requesting.${viewport.id}.exactly-one-chosen-retire`,
        onlyChosenRetireOnce(heldSnap.calls),
      );
      recordCheck(
        `selected-remove-requesting.${viewport.id}.no-other-delete-purge-retry`,
        noDeletePurge(heldSnap.calls) &&
          commandDeltaCount(
            before.calls,
            heldSnap.calls,
            (command) =>
              /delete|purge|retry|recover/.test(command) ||
              command === "control_download" ||
              command === "bulk_control" ||
              command === "pause_from_queue_snapshot" ||
              /^add_/.test(command),
          ) === 0,
      );
      await assertRetireSecretsAbsent(
        page,
        `selected-remove-requesting.${viewport.id}.no-synthetic-secrets`,
      );
      await captureState(page, viewport, "selected-remove-requesting");

      currentStep = "selected-remove-unconfirmed";
      await page.evaluate(() =>
        window.__VISUAL_PROOF__.control.releaseHeldRetire("ambiguous"),
      );
      await waitHeldRetires(page, 0, "selected-remove-unconfirmed-released");
      await waitSelectedResults(
        page,
        [
          "Selected removal results for 2 captured records.",
          `Request 1 — ${SELECTED_REMOVE_UNCONFIRMED_LABEL}`,
          `Request 2 — ${SELECTED_REMOVE_NOT_ATTEMPTED_LABEL}`,
          SELECTED_REMOVE_UNCONFIRMED_NOTICE,
        ],
        "selected-remove-unconfirmed-status",
      );
      const after = await snapshotProof(page);
      recordCheck(
        `selected-remove-unconfirmed.${viewport.id}.exactly-one-retire`,
        onlyChosenRetireOnce(after.calls),
      );
      recordCheck(
        `selected-remove-unconfirmed.${viewport.id}.no-retry-other-delete-purge`,
        noDeletePurge(after.calls) &&
          commandDeltaCount(
            heldSnap.calls,
            after.calls,
            (command) =>
              /retire|delete|purge|retry|recover/.test(command) ||
              command === "control_download" ||
              command === "bulk_control" ||
              command === "pause_from_queue_snapshot" ||
              /^add_/.test(command),
          ) === 0,
      );
      await assertRetireSecretsAbsent(
        page,
        `selected-remove-unconfirmed.${viewport.id}.no-synthetic-secrets`,
      );
      await captureState(page, viewport, "selected-remove-unconfirmed");
    } finally {
      await settleAndClose(page, context);
    }
  }

  // Requested (fresh page): two valid selected ACKs; both ordinals read
  // REQUESTED and exactly the chosen+other retire IPCs were sent.
  {
    const { context, page, loc } = await openFreshSelectedPage();
    try {
      currentStep = "selected-remove-requested";
      await gotoConnectedSelected(page, "selected-remove-requested");
      await setupTwoSelected(page, loc, "selected-remove-requested");
      await page.evaluate(() =>
        window.__VISUAL_PROOF__.control.setSelectedRetireOutcomes(["ack", "ack"]),
      );
      const before = await snapshotProof(page);
      await openSelectedConfirm(page, loc, "selected-remove-requested");
      await loc.selectedConfirmButton.click();
      await waitSelectedResults(
        page,
        [
          "Selected removal results for 2 captured records.",
          `Request 1 — ${SELECTED_REMOVE_REQUESTED_LABEL}`,
          `Request 2 — ${SELECTED_REMOVE_REQUESTED_LABEL}`,
        ],
        "selected-remove-requested-status",
      );
      await waitFor(async () => {
        const snap = await snapshotProof(page);
        const labels = retireLabelCounts(snap.calls);
        return retireInvocationCount(snap.calls) === 2 &&
          labels.chosen === 1 &&
          labels.other === 1 &&
          labels["stale-token"] === 0 &&
          labels["stale-epoch"] === 0 &&
          labels.unsupported === 0 &&
          labels.malformed === 0 &&
          labels.missing === 0 &&
          labels.unknown === 0
          ? snap
          : null;
      }, "selected-remove-requested-two-acks-ipc");
      const after = await snapshotProof(page);
      const labels = retireLabelCounts(after.calls);
      recordCheck(
        `selected-remove-requested.${viewport.id}.exactly-two-chosen-other-retire`,
        retireInvocationCount(after.calls) === 2 &&
          labels.chosen === 1 &&
          labels.other === 1 &&
          labels["stale-token"] === 0 &&
          labels["stale-epoch"] === 0 &&
          labels.unsupported === 0 &&
          labels.malformed === 0 &&
          labels.missing === 0 &&
          labels.unknown === 0,
      );
      recordCheck(
        `selected-remove-requested.${viewport.id}.no-delete-purge-retry`,
        noDeletePurge(after.calls) &&
          commandDeltaCount(
            before.calls,
            after.calls,
            (command) =>
              /delete|purge|retry|recover/.test(command) ||
              command === "control_download" ||
              command === "bulk_control" ||
              command === "pause_from_queue_snapshot" ||
              /^add_/.test(command),
          ) === 0,
      );
      await assertRetireSecretsAbsent(
        page,
        `selected-remove-requested.${viewport.id}.no-synthetic-secrets`,
      );
      await captureState(page, viewport, "selected-remove-requested");
    } finally {
      await settleAndClose(page, context);
    }
  }

  // Previous connection (fresh page): copy the single-retire reconnect
  // flow with no new fixture API — hold the first selected retire, real
  // Disconnect + Start bundled daemon, capture the previous-connection
  // results while the IPC is still held, then release the late ACK and
  // assert no new retire IPC before bounded cleanup in finally.
  {
    const { context, page, loc } = await openFreshSelectedPage();
    try {
      currentStep = "selected-remove-previous-connection";
      await gotoConnectedSelected(page, "selected-remove-previous-connection");
      await setupTwoSelected(page, loc, "selected-remove-previous-connection");
      const before = await snapshotProof(page);
      await openSelectedConfirm(page, loc, "selected-remove-previous-connection");
      await page.evaluate(() => window.__VISUAL_PROOF__.control.holdNextRetire());
      await loc.selectedConfirmButton.click();
      await waitOneChosenRetire(
        page,
        "selected-remove-previous-connection-one-chosen-ipc",
      );
      await waitHeldRetires(page, 1, "selected-remove-previous-connection-held");
      await waitSelectedResults(
        page,
        [
          "Sending removal requests for 2 captured records.",
          `Request 1 — ${SELECTED_REMOVE_REQUESTING_LABEL}`,
          `Request 2 — ${SELECTED_REMOVE_NOT_ATTEMPTED_LABEL}`,
        ],
        "selected-remove-previous-connection-requesting",
      );
      const heldSnap = await snapshotProof(page);
      recordCheck(
        `selected-remove-previous-connection.${viewport.id}.held-exactly-one-chosen-retire`,
        onlyChosenRetireOnce(heldSnap.calls) &&
          noDeletePurge(heldSnap.calls) &&
          commandDeltaCount(
            before.calls,
            heldSnap.calls,
            (command) =>
              /delete|purge|retry|recover/.test(command) ||
              command === "control_download" ||
              command === "bulk_control" ||
              command === "pause_from_queue_snapshot" ||
              /^add_/.test(command),
          ) === 0,
      );

      await page.getByRole("button", { name: "Disconnect", exact: true }).click();
      await waitFor(async () => {
        const badge = await page.locator(".conn-badge").textContent().catch(() => "");
        return badge?.includes("Offline") ? badge : null;
      }, "selected-remove-previous-connection-offline");
      await waitHeldRetires(page, 1, "selected-remove-previous-connection-held-offline");
      await page.getByRole("button", { name: "Start bundled daemon", exact: true }).click();
      await waitFor(async () => {
        const badge = await page.locator(".conn-badge").textContent().catch(() => "");
        return badge?.includes("Connected") ? badge : null;
      }, "selected-remove-previous-connection-connected");
      await waitFor(
        async () => ((await loc.chosenCheckbox.count()) === 1 ? true : null),
        "selected-remove-previous-connection-rows-returned",
      );
      await waitSelectedResults(
        page,
        [
          "Previous connection selected removal results for 2 captured records.",
          `Request 1 — ${SELECTED_REMOVE_UNCONFIRMED_LABEL}`,
          `Request 2 — ${SELECTED_REMOVE_NOT_ATTEMPTED_LABEL}`,
          SELECTED_REMOVE_UNCONFIRMED_NOTICE,
        ],
        "selected-remove-previous-connection-status",
      );
      await waitHeldRetires(page, 1, "selected-remove-previous-connection-held-before-capture");
      const afterReconnect = await snapshotProof(page);
      recordCheck(
        `selected-remove-previous-connection.${viewport.id}.no-retry-on-reconnect`,
        onlyChosenRetireOnce(afterReconnect.calls) &&
          noDeletePurge(afterReconnect.calls) &&
          commandDeltaCount(
            heldSnap.calls,
            afterReconnect.calls,
            (command) =>
              /retire|delete|purge|retry|recover/.test(command) ||
              command === "control_download" ||
              command === "bulk_control" ||
              command === "pause_from_queue_snapshot" ||
              /^add_/.test(command),
          ) === 0,
      );
      await assertRetireSecretsAbsent(
        page,
        `selected-remove-previous-connection.${viewport.id}.no-synthetic-secrets`,
      );
      await captureState(page, viewport, "selected-remove-previous-connection");

      await page.evaluate(() =>
        window.__VISUAL_PROOF__.control.releaseHeldRetire("ack"),
      );
      await waitHeldRetires(page, 0, "selected-remove-previous-connection-late-released");
      const lateSnap = await snapshotProof(page);
      recordCheck(
        `selected-remove-previous-connection.${viewport.id}.late-release-no-new-retire`,
        onlyChosenRetireOnce(lateSnap.calls) &&
          noDeletePurge(lateSnap.calls) &&
          commandDeltaCount(
            afterReconnect.calls,
            lateSnap.calls,
            (command) => /retire|delete|purge|retry|recover/.test(command),
          ) === 0,
      );
    } finally {
      await settleAndClose(page, context);
    }
  }
}

// Independent queue scenario: a fresh page (its own mock state, empty
// snapshot until armed) per viewport. The mock is armed through
// window.__VISUAL_PROOF__.control only; every visible state below is
// reached by clicking the real Refresh button, the real row checkbox,
// the real selected-Pause button, and the real add form. Nothing here
// touches the DOM directly — locators only observe and click.
async function runQueueViewport(browser, viewport) {
  currentViewport = viewport.id;
  const context = await browser.newContext({
    viewport: { width: viewport.width, height: viewport.height },
    isMobile: viewport.isMobile,
    hasTouch: viewport.hasTouch,
  });
  await context.route("**/*", (route) => {
    const url = new URL(route.request().url());
    if (url.hostname === HOST || url.hostname === "localhost") {
      void route.continue();
    } else {
      externalBlocked += 1;
      void route.abort();
    }
  });
  const page = await context.newPage();
  page.on("console", (msg) => {
    if (msg.type() === "error") consoleErrorCount += 1;
  });
  page.on("pageerror", () => {
    pageErrorCount += 1;
  });

  const chosenCheckbox = page.getByRole("checkbox", {
    name: `Select ${CHOSEN_QUEUE_ROW?.name ?? ""} for bulk action`,
  });
  const otherCheckbox = page.getByRole("checkbox", {
    name: `Select ${OTHER_QUEUE_ROW?.name ?? ""} for bulk action`,
  });
  const selectedPauseButton = page.getByRole("button", {
    name: /^Pause \d+ visible selected downloads$/,
  });
  const chosenRow = page.locator("li.row", { hasText: CHOSEN_QUEUE_ROW?.name ?? "" });
  const otherRow = page.locator("li.row", { hasText: OTHER_QUEUE_ROW?.name ?? "" });

  try {
    currentStep = "queue-normal";
    await page.goto(PROOF_URL, { waitUntil: "domcontentloaded" });
    await waitFor(async () => {
      const badge = await page.locator(".conn-badge").textContent().catch(() => "");
      return badge?.includes("Connected") ? badge : null;
    }, "queue-connected-badge");
    await waitFor(async () => {
      const help = await page.locator("#hash-batch-help").textContent().catch(() => "");
      return help?.includes("Default for future batches: off.") ? help : null;
    }, "queue-hash-default-loaded");
    recordCheck(
      `queue-normal.${viewport.id}.two-fixture-rows`,
      QUEUE_ROWS.length === 2 && CHOSEN_QUEUE_ROW !== null && OTHER_QUEUE_ROW !== null,
    );
    // Arm the mock snapshot, then drive it in with the real Refresh button.
    await page.evaluate(() => window.__VISUAL_PROOF__.control.enableQueueScenario());
    await page.getByRole("button", { name: "Refresh", exact: true }).click();
    // Row names render single-line with ellipsis on narrow viewports, so
    // wait on the checkboxes' full accessible names instead of innerText.
    await waitFor(
      async () => ((await chosenCheckbox.count()) === 1 ? true : null),
      "queue-chosen-row-visible",
    );
    await waitFor(
      async () => ((await otherCheckbox.count()) === 1 ? true : null),
      "queue-other-row-visible",
    );
    recordCheck(
      `queue-normal.${viewport.id}.two-rows-visible`,
      (await page.locator("li.row").count()) === 2 &&
        (await chosenCheckbox.count()) === 1 &&
        (await otherCheckbox.count()) === 1,
    );
    recordCheck(
      `queue-normal.${viewport.id}.none-selected`,
      (await pageText(page)).includes("0 selected") &&
        !(await chosenCheckbox.isChecked()) &&
        !(await otherCheckbox.isChecked()),
    );
    recordCheck(
      `queue-normal.${viewport.id}.pause-disabled-unselected`,
      await selectedPauseButton.isDisabled(),
    );
    recordCheck(
      `queue-normal.${viewport.id}.no-admission-notice`,
      !(await pageText(page)).includes("Initial add attempts could not be confirmed"),
    );
    recordCheck(
      `queue-normal.${viewport.id}.no-pause-result-yet`,
      !(await pageText(page)).includes("Pause requested"),
    );
    await assertQueueIdsAbsent(page, `queue-normal.${viewport.id}.no-queue-ids-shown`);
    await captureState(page, viewport, "queue-normal");

    // Selected: check only the chosen row through its real checkbox.
    currentStep = "queue-selected";
    await chosenCheckbox.check();
    await waitForText(page, "1 selected", "queue-one-selected");
    recordCheck(
      `queue-selected.${viewport.id}.chosen-checked-only`,
      (await chosenCheckbox.isChecked()) && !(await otherCheckbox.isChecked()),
    );
    recordCheck(
      `queue-selected.${viewport.id}.pause-enabled`,
      !(await selectedPauseButton.isDisabled()),
    );
    await assertQueueIdsAbsent(page, `queue-selected.${viewport.id}.no-queue-ids-shown`);
    const beforePause = await snapshotProof(page);
    const beforePauseLabels = pauseLabelCounts(beforePause.calls);
    recordCheck(
      `queue-selected.${viewport.id}.no-pause-yet`,
      beforePauseLabels.chosen === 0 &&
        beforePauseLabels.other === 0 &&
        beforePauseLabels.unknown === 0,
    );
    await captureState(page, viewport, "queue-selected");

    // Busy: hold the next pause IPC in the mock, then click the real
    // selected-Pause button. Screenshot while the IPC is still held (the
    // real controller has no timeout here; it waits for the ACK).
    currentStep = "queue-busy";
    await page.evaluate(() => window.__VISUAL_PROOF__.control.holdNextQueuePause());
    await selectedPauseButton.click();
    // .btn has text-transform: uppercase (QueueScreen.svelte), so
    // body.innerText renders this label as "REQUESTING…" while the pause
    // is held; wait on the button's exact DOM text instead, as the settled
    // wait below already does. The other queue waits target .select-count,
    // .select-note, and the App admission classes (.add-feedback /
    // .admission-status), none of which carry text-transform, so their
    // innerText waits stay exact. The held-IPC wait and the
    // disabled/aria-busy checks below are unchanged.
    await waitFor(async () => {
      const text = (await selectedPauseButton.textContent().catch(() => "")) ?? "";
      return text.trim() === "Requesting…" ? text : null;
    }, "queue-pause-requesting");
    await waitFor(async () => {
      const held = await proofQueuePause(page);
      return held && held.heldPauses === 1 ? held : null;
    }, "queue-pause-held");
    await captureState(page, viewport, "queue-busy");
    recordCheck(
      `queue-busy.${viewport.id}.button-disabled`,
      await selectedPauseButton.isDisabled(),
    );
    recordCheck(
      `queue-busy.${viewport.id}.button-busy-aria`,
      (await selectedPauseButton.getAttribute("aria-busy")) === "true",
    );
    recordCheck(
      `queue-busy.${viewport.id}.sending-text`,
      (await pageText(page)).includes(
        "Sending requests for rows visible and selected when Pause was pressed.",
      ),
    );
    await assertQueueIdsAbsent(page, `queue-busy.${viewport.id}.no-queue-ids-shown`);
    let snap = await snapshotProof(page);
    recordQueuePauseInvariants("queue-busy", viewport.id, beforePause, snap);

    // Result: release the held pause as an ACK for the chosen row only.
    // The report must read as a request, never a terminal paused state:
    // the caveat stays verbatim and the row still reads active.
    currentStep = "queue-result";
    await page.evaluate(() => window.__VISUAL_PROOF__.control.releaseHeldQueuePause());
    await waitForText(
      page,
      `Request 1 — ${CHOSEN_QUEUE_RESULT_NAME} — Pause requested`,
      "queue-pause-result",
    );
    await waitFor(async () => {
      const disabled = await selectedPauseButton.isDisabled().catch(() => true);
      const text = await selectedPauseButton.textContent().catch(() => "");
      return !disabled && text?.includes("Pause") && !text.includes("Requesting")
        ? true
        : null;
    }, "queue-pause-settled");
    await captureState(page, viewport, "queue-result");
    const resultText = await pageText(page);
    recordCheck(
      `queue-result.${viewport.id}.pause-requested-report`,
      resultText.includes(
        "Pause request results for rows visible and selected when Pause was pressed:",
      ) && resultText.includes(`Request 1 — ${CHOSEN_QUEUE_RESULT_NAME} — Pause requested`),
    );
    recordCheck(
      `queue-result.${viewport.id}.acknowledged-not-terminal`,
      (((await page.locator("#selected-pause-help").textContent().catch(() => "")) ?? "").includes(
        "Acknowledged means Pause was requested, not necessarily paused.",
      )) &&
        resultText.includes(`Request 1 — ${CHOSEN_QUEUE_RESULT_NAME} — Pause requested`) &&
        !resultText.includes(`${CHOSEN_QUEUE_RESULT_NAME} — Paused`),
    );
    recordCheck(
      `queue-result.${viewport.id}.rows-still-active-queued`,
      (await chosenRow.getAttribute("data-status")) === "active" &&
        (await otherRow.getAttribute("data-status")) === "queued",
    );
    recordCheck(
      `queue-result.${viewport.id}.selection-kept`,
      (await pageText(page)).includes("1 selected") && (await chosenCheckbox.isChecked()),
    );
    await assertQueueIdsAbsent(page, `queue-result.${viewport.id}.no-queue-ids-shown`);
    snap = await snapshotProof(page);
    recordQueuePauseInvariants("queue-result", viewport.id, beforePause, snap);

    // Admission with selected queue: submit the ambiguous line through
    // the real add form while both rows and the checked selection stay
    // visible. The notice must appear without touching the queue or
    // causing any further pause call.
    currentStep = "queue-admission";
    const beforeAdmission = await snapshotProof(page);
    const addForm = page.locator('section[aria-label="Add downloads"]').locator("form").first();
    await page.locator("#add-url").fill(SAMPLE.ambiguous);
    await addForm.locator('button[type="submit"]').click();
    await waitForText(
      page,
      "Outcome unclear. Reveal link can show the original request, if available. Status alone does not confirm it was admitted. Check status does not retry, add, or delete anything.",
      "queue-admission-notice",
    );
    await waitForText(page, "1 unconfirmed link kept separately from the editor.", "queue-admission-unconfirmed-note");
    await assertAmbiguousAbsent(page, `queue-admission.${viewport.id}.no-ambiguous-shown`);
    await assertQueueIdsAbsent(page, `queue-admission.${viewport.id}.no-queue-ids-shown`);
    await assertGenericBatchLink(page, `queue-admission.${viewport.id}.batch-generic-link`);
    recordCheck(
      `queue-admission.${viewport.id}.queue-still-visible-selected`,
      (await page.locator("li.row").count()) === 2 &&
        (await pageText(page)).includes("1 selected") &&
        (await chosenCheckbox.isChecked()),
    );
    recordCheck(
      `queue-admission.${viewport.id}.draft-empty`,
      (await textareaValue(page)) === "",
    );
    snap = await snapshotProof(page);
    const admissionPauseBefore = pauseLabelCounts(beforeAdmission.calls);
    const admissionPauseAfter = pauseLabelCounts(snap.calls);
    recordCheck(
      `queue-admission.${viewport.id}.no-extra-pause`,
      admissionPauseAfter.chosen === admissionPauseBefore.chosen &&
        admissionPauseAfter.other === admissionPauseBefore.other &&
        admissionPauseAfter.unknown === admissionPauseBefore.unknown,
    );
    recordCheck(`queue-admission.${viewport.id}.no-delete`, deleteCount(snap.calls) === 0);
    recordCheck(
      `queue-admission.${viewport.id}.correlated-once`,
      snap.admission.reserve === beforeAdmission.admission.reserve + 1 &&
        snap.admission.addMatched === beforeAdmission.admission.addMatched + 1 &&
        snap.admission.addUnmatched === 0,
    );
    await captureState(page, viewport, "queue-admission");

    queuePauseByViewport[viewport.id] = {
      commands: commandCounts(snap.calls),
      pauseLabels: pauseLabelCounts(snap.calls),
      rows: QUEUE_ROWS.length,
    };
  } catch (failure) {
    // No failure screenshot is written: the rendered page may contain
    // forbidden synthetic tokens/ids. Bounded sanitized diagnostics.json
    // (written by main) is the only failure record.
    throw failure;
  } finally {
    // Best-effort: settle any held mock IPC so no promise outlives the page.
    await page
      .evaluate(() => {
        window.__VISUAL_PROOF__?.control.settleAllHeld();
      })
      .catch(() => {});
    await context.close();
  }
}

// Independent reveal scenario: a fresh page (its own mock state) per
// viewport. The ambiguous line is submitted through the real add form;
// every later state is reached by keyboard-activating the real focused
// Reveal link / Hide link buttons — never by touching App state. The
// exact synthetic original may appear only in the reveal-shown PNG.
async function runRevealViewport(browser, viewport) {
  currentViewport = viewport.id;
  const context = await browser.newContext({
    viewport: { width: viewport.width, height: viewport.height },
    isMobile: viewport.isMobile,
    hasTouch: viewport.hasTouch,
  });
  await context.route("**/*", (route) => {
    const url = new URL(route.request().url());
    if (url.hostname === HOST || url.hostname === "localhost") {
      void route.continue();
    } else {
      externalBlocked += 1;
      void route.abort();
    }
  });
  const page = await context.newPage();
  page.on("console", (msg) => {
    if (msg.type() === "error") consoleErrorCount += 1;
  });
  page.on("pageerror", () => {
    pageErrorCount += 1;
  });
  let navigations = 0;
  page.on("framenavigated", (frame) => {
    if (frame === page.mainFrame()) navigations += 1;
  });

  const revealButton = page.getByRole("button", {
    name: /^Reveal link for admission warning 1$/,
  });
  const hideButton = page.getByRole("button", {
    name: /^Hide link for admission warning 1$/,
  });
  const revealedPanel = page.locator(".admission-link-value");

  try {
    currentStep = "reveal-hidden";
    await page.goto(PROOF_URL, { waitUntil: "domcontentloaded" });
    await waitFor(async () => {
      const badge = await page.locator(".conn-badge").textContent().catch(() => "");
      return badge?.includes("Connected") ? badge : null;
    }, "reveal-connected-badge");
    await waitFor(async () => {
      const help = await page.locator("#hash-batch-help").textContent().catch(() => "");
      return help?.includes("Default for future batches: off.") ? help : null;
    }, "reveal-hash-default-loaded");
    const addForm = page.locator('section[aria-label="Add downloads"]').locator("form").first();
    await page.locator("#add-url").fill(SAMPLE.ambiguous);
    await addForm.locator('button[type="submit"]').click();
    await waitForText(
      page,
      "Outcome unclear. Reveal link can show the original request, if available. Status alone does not confirm it was admitted. Check status does not retry, add, or delete anything.",
      "reveal-ambiguous-notice",
    );
    await waitForText(page, "1 unconfirmed link kept separately from the editor.", "reveal-unconfirmed-note");
    await waitForText(page, REVEAL_PRIVACY_WARNING, "reveal-privacy-warning");
    // Hidden (before any click): privacy warning present and wired to
    // the toggle, toggle collapsed, exact link absent from DOM + draft.
    recordCheck(
      `reveal-hidden.${viewport.id}.privacy-warning-before-click`,
      (await pageText(page)).includes(REVEAL_PRIVACY_WARNING),
    );
    const describedByWarning = await page.evaluate(() => {
      const toggle = document.querySelector('button[data-admission-action="reveal"]');
      const targetId = toggle?.getAttribute("aria-describedby") ?? "";
      const target = targetId ? document.getElementById(targetId) : null;
      return (
        !!target &&
        (target.textContent ?? "").includes(
          "Warning: revealing shows the full original link for this attempt as plain text. Links can contain secrets and can be visible to anyone viewing this screen.",
        )
      );
    });
    recordCheck(
      `reveal-hidden.${viewport.id}.privacy-warning-describedby`,
      describedByWarning,
    );
    recordCheck(
      `reveal-hidden.${viewport.id}.aria-expanded-false-before`,
      (await revealButton.getAttribute("aria-expanded")) === "false",
    );
    recordCheck(
      `reveal-hidden.${viewport.id}.signature-absent-dom-draft`,
      await sensitiveAbsentFromDom(page),
    );
    recordCheck(
      `reveal-hidden.${viewport.id}.exact-link-not-rendered`,
      (await revealedPanel.count()) === 0,
    );
    recordCheck(
      `reveal-hidden.${viewport.id}.draft-empty`,
      (await textareaValue(page)) === "",
    );
    const hiddenSnap = await snapshotProof(page);
    recordCheck(
      `reveal-hidden.${viewport.id}.correlated-once`,
      hiddenSnap.admission !== null &&
        hiddenSnap.admission.reserve === 1 &&
        hiddenSnap.admission.addMatched === 1 &&
        hiddenSnap.admission.addUnmatched === 0 &&
        hiddenSnap.admission.checkMatched === 0 &&
        hiddenSnap.admission.releaseMatched === 0 &&
        otherAddCount(hiddenSnap.calls) === 0 &&
        deleteCount(hiddenSnap.calls) === 0,
    );
    // Hidden state only: the batch display is generic (Link 1) and its
    // path is absent too — never asserted here after Reveal is shown.
    await assertGenericBatchLink(page, `reveal-hidden.${viewport.id}.batch-generic-link`);
    await captureState(page, viewport, "reveal-hidden");

    // Shown: focus the real Reveal link button (keyboard focus lands on
    // it), then activate it with a real Enter key press.
    currentStep = "reveal-shown";
    const beforeReveal = await snapshotProof(page);
    const urlBeforeReveal = page.url();
    const navigationsBeforeReveal = navigations;
    const externalBeforeReveal = externalBlocked;
    await revealButton.focus();
    recordCheck(
      `reveal-hidden.${viewport.id}.focus-to-toggle`,
      await toggleButtonHasFocus(page),
    );
    await revealButton.press("Enter");
    await waitFor(async () => {
      if ((await revealedPanel.count()) !== 1) return null;
      const value = await revealedPanel.textContent();
      return value === SAMPLE.ambiguous ? value : null;
    }, "reveal-shown-exact-link");
    await waitFor(
      async () =>
        (await hideButton.getAttribute("aria-expanded").catch(() => null)) === "true"
          ? true
          : null,
      "reveal-shown-aria-expanded",
    );
    await captureState(page, viewport, "reveal-shown");
    const shownText = await pageText(page);
    recordCheck(
      `reveal-shown.${viewport.id}.exact-original-visible`,
      ((await revealedPanel.textContent().catch(() => "")) ?? "") === SAMPLE.ambiguous &&
        shownText.includes(SAMPLE.ambiguous),
    );
    recordCheck(
      `reveal-shown.${viewport.id}.aria-expanded-true`,
      (await hideButton.getAttribute("aria-expanded")) === "true",
    );
    recordCheck(
      `reveal-shown.${viewport.id}.privacy-warning-still-present`,
      shownText.includes(REVEAL_PRIVACY_WARNING),
    );
    recordCheck(
      `reveal-shown.${viewport.id}.draft-empty`,
      (await textareaValue(page)) === "",
    );
    recordCheck(
      `reveal-shown.${viewport.id}.focus-on-toggle`,
      await toggleButtonHasFocus(page),
    );
    recordCheck(
      `reveal-shown.${viewport.id}.no-navigation`,
      page.url() === urlBeforeReveal && navigations === navigationsBeforeReveal,
    );
    recordCheck(
      `reveal-shown.${viewport.id}.no-external-requests`,
      externalBlocked === externalBeforeReveal,
    );
    const afterReveal = await snapshotProof(page);
    recordStepInvariants("reveal-shown", viewport.id, beforeReveal, afterReveal, {});
    recordToggleNoIpc("reveal-shown", viewport.id, beforeReveal, afterReveal);

    // Re-hidden: Enter on the still-focused Hide link button. The exact
    // link must leave the DOM entirely and focus must stay on the toggle.
    currentStep = "reveal-rehidden";
    const beforeHide = afterReveal;
    const urlBeforeHide = page.url();
    const navigationsBeforeHide = navigations;
    const externalBeforeHide = externalBlocked;
    await hideButton.press("Enter");
    await waitFor(
      async () => ((await revealedPanel.count()) === 0 ? true : null),
      "reveal-rehidden-panel-gone",
    );
    await waitFor(
      async () =>
        (await revealButton.getAttribute("aria-expanded").catch(() => null)) === "false"
          ? true
          : null,
      "reveal-rehidden-aria-expanded",
    );
    recordCheck(
      `reveal-rehidden.${viewport.id}.signature-absent-dom-draft`,
      await sensitiveAbsentFromDom(page),
    );
    recordCheck(
      `reveal-rehidden.${viewport.id}.exact-link-not-rendered`,
      (await revealedPanel.count()) === 0,
    );
    recordCheck(
      `reveal-rehidden.${viewport.id}.draft-empty`,
      (await textareaValue(page)) === "",
    );
    recordCheck(
      `reveal-rehidden.${viewport.id}.aria-expanded-false-after`,
      (await revealButton.getAttribute("aria-expanded")) === "false",
    );
    recordCheck(
      `reveal-rehidden.${viewport.id}.focus-on-toggle`,
      await toggleButtonHasFocus(page),
    );
    recordCheck(
      `reveal-rehidden.${viewport.id}.no-navigation`,
      page.url() === urlBeforeHide && navigations === navigationsBeforeHide,
    );
    recordCheck(
      `reveal-rehidden.${viewport.id}.no-external-requests`,
      externalBlocked === externalBeforeHide,
    );
    const afterHide = await snapshotProof(page);
    recordStepInvariants("reveal-rehidden", viewport.id, beforeHide, afterHide, {});
    recordToggleNoIpc("reveal-rehidden", viewport.id, beforeHide, afterHide);
    await captureState(page, viewport, "reveal-rehidden");
  } catch (failure) {
    // No failure screenshot is written: the rendered page may contain
    // forbidden synthetic tokens/ids. Bounded sanitized diagnostics.json
    // (written by main) is the only failure record.
    throw failure;
  } finally {
    // Best-effort: settle any held mock IPC so no promise outlives the page.
    await page
      .evaluate(() => {
        window.__VISUAL_PROOF__?.control.settleAllHeld();
      })
      .catch(() => {});
    await context.close();
  }
}

// Independent conditional record-retirement scenario: a fresh page (its own
// synthetic IPC mock state) per viewport. Every visible state is reached by
// clicking real Refresh/row/Remove/Confirm/Disconnect/Start buttons; control
// only arms the fixture's next snapshot/replacement/retire reply. No DOM
// state is forged and no screenshot is fabricated.
async function runRetireViewport(browser, viewport) {
  currentViewport = viewport.id;
  const context = await browser.newContext({
    viewport: { width: viewport.width, height: viewport.height },
    isMobile: viewport.isMobile,
    hasTouch: viewport.hasTouch,
  });
  await context.route("**/*", (route) => {
    const url = new URL(route.request().url());
    if (url.hostname === HOST || url.hostname === "localhost") {
      void route.continue();
    } else {
      externalBlocked += 1;
      void route.abort();
    }
  });
  const page = await context.newPage();
  page.on("console", (msg) => {
    if (msg.type() === "error") consoleErrorCount += 1;
  });
  page.on("pageerror", () => {
    pageErrorCount += 1;
  });

  const chosenName = CHOSEN_QUEUE_ROW?.name ?? "";
  const replacementName = RETIRE_REPLACEMENT_NAME;
  const rowMain = (name) =>
    page.locator("li.row").filter({ hasText: name }).locator("button.row-main");
  const removeEnabled = (name) =>
    page.getByRole("button", { name: `Remove ${name} from queue`, exact: true });
  const removeUnavailable = (name) =>
    page.getByRole("button", {
      name: `Remove ${name} from queue ${REMOVE_UNAVAILABLE_LABEL_SUFFIX}`,
      exact: true,
    });
  const confirmGroup = (name) =>
    page.getByRole("group", { name: `Confirm removal of ${name}`, exact: true });
  const confirmButton = page.getByRole("button", { name: /^Confirm remove$/i });
  const cancelButton = page.getByRole("button", { name: /^Cancel$/i });
  const refreshButton = page.getByRole("button", { name: "Refresh", exact: true });
  const unavailableNote = page.getByText(REMOVE_UNAVAILABLE_NOTE, { exact: true });
  const busyNote = page.getByText(REMOVE_BUSY_NOTE, { exact: true });
  const refreshAndWait = async (label) => {
    const before = await snapshotProof(page);
    const beforeSnapshots = snapshotCommandCount(before.calls);
    await refreshButton.click();
    // Deterministic rendered-snapshot barrier, evaluated atomically in one
    // page task: a post-click snapshot invocation must exist AND the App DOM
    // must show that read settled (Daemon-connection Refresh button enabled
    // labelled "Refresh", badge exactly "Connected" — not "Refreshing…").
    // The controller emits items + refreshing=false together and the Svelte
    // flush (microtask) precedes the next evaluate task, so settled DOM
    // implies the snapshot was rendered; a stale pre-click render cannot
    // satisfy it once the click's read is in flight. No fixed sleep is used
    // as a barrier (waitFor only polls the observation).
    await waitFor(async () => {
      const rendered = await page.evaluate((beforeCount) => {
        const proof = window.__VISUAL_PROOF__;
        const invocations = proof
          ? proof.calls.filter((c) => c.command === "list_downloads_snapshot").length
          : 0;
        const conn = document.querySelector('section[aria-label="Daemon connection"]');
        const btn = conn
          ? Array.from(conn.querySelectorAll("button")).find((b) =>
              ["Refresh", "Refreshing…"].includes((b.textContent ?? "").trim()),
            )
          : undefined;
        const badge = (document.querySelector(".conn-badge")?.textContent ?? "").trim();
        const settled =
          btn instanceof HTMLButtonElement &&
          !btn.disabled &&
          (btn.textContent ?? "").trim() === "Refresh" &&
          badge === "Connected";
        return invocations > beforeCount && settled;
      }, beforeSnapshots);
      return rendered ? true : null;
    }, `${label}-refresh-rendered`);
  };
  const waitHeldRetire = (count, label) =>
    waitFor(async () => {
      const held = await proofRetire(page);
      return held && held.heldRetires === count ? held : null;
    }, label);
  const openConfirm = async (name, label) => {
    await removeEnabled(name).click();
    await waitFor(
      async () => ((await confirmGroup(name).count()) === 1 ? true : null),
      `${label}-confirm-group`,
    );
  };

  try {
    currentStep = "retire-selected";
    await page.goto(PROOF_URL, { waitUntil: "domcontentloaded" });
    await waitFor(async () => {
      const badge = await page.locator(".conn-badge").textContent().catch(() => "");
      return badge?.includes("Connected") ? badge : null;
    }, "retire-connected-badge");
    await waitFor(async () => {
      const help = await page.locator("#hash-batch-help").textContent().catch(() => "");
      return help?.includes("Default for future batches: off.") ? help : null;
    }, "retire-hash-default-loaded");
    await page.evaluate(() => window.__VISUAL_PROOF__.control.enableRetireScenario());
    await refreshAndWait("retire-selected");
    await waitFor(
      async () => ((await rowMain(chosenName).count()) === 1 ? true : null),
      "retire-chosen-row-visible",
    );
    await waitFor(
      async () => ((await removeEnabled(chosenName).count()) === 1 ? true : null),
      "retire-remove-enabled-visible",
    );
    const selectedRemove = removeEnabled(chosenName);
    recordCheck(
      `retire-selected.${viewport.id}.remove-enabled`,
      !(await selectedRemove.isDisabled()) &&
        (await selectedRemove.getAttribute("aria-expanded")) === "false",
    );
    await recordControlInViewport(
      page,
      selectedRemove,
      `retire-selected.${viewport.id}.remove-in-viewport`,
    );
    recordCheck(
      `retire-selected.${viewport.id}.fixture-supported-identity`,
      Boolean(CHOSEN_QUEUE_ROW?.incarnation && OTHER_QUEUE_ROW?.incarnation),
    );
    await assertRetireSecretsAbsent(
      page,
      `retire-selected.${viewport.id}.no-synthetic-secrets`,
    );
    await captureState(page, viewport, "retire-selected");

    // Confirmation: real Remove click; the product moves keyboard focus to the
    // Confirm remove button via queueMicrotask (observed, never forced here).
    currentStep = "retire-confirm";
    const beforeConfirm = await snapshotProof(page);
    await openConfirm(chosenName, "retire-confirm");
    await waitForText(page, REMOVE_CONFIRM_WARNING, "retire-confirm-warning");
    await waitFor(
      async () =>
        (await confirmButton
          .evaluate((el) => el === document.activeElement)
          .catch(() => false))
          ? true
          : null,
      "retire-confirm-focus",
    );
    const confirmText = await pageText(page);
    const confirmWarning = page.locator(".remove-explain");
    const confirmFocused = await confirmButton.evaluate((el) => el === document.activeElement);
    recordCheck(
      `retire-confirm.${viewport.id}.warning-exact`,
      confirmText.includes(REMOVE_CONFIRM_WARNING) &&
        confirmText.includes("Completed final files, partial working files, and backups remain."),
    );
    recordCheck(
      `retire-confirm.${viewport.id}.confirm-focus`,
      confirmFocused,
    );
    recordCheck(
      `retire-confirm.${viewport.id}.controls-enabled-accessible`,
      !(await confirmButton.isDisabled()) &&
        !(await cancelButton.isDisabled()) &&
        (await confirmGroup(chosenName).count()) === 1 &&
        (await removeEnabled(chosenName).count()) === 0,
    );
    await recordControlInViewport(
      page,
      confirmWarning,
      `retire-confirm.${viewport.id}.warning-in-viewport`,
    );
    await recordControlInViewport(
      page,
      confirmButton,
      `retire-confirm.${viewport.id}.confirm-in-viewport`,
    );
    await recordControlInViewport(
      page,
      cancelButton,
      `retire-confirm.${viewport.id}.cancel-in-viewport`,
    );
    const snapConfirm = await snapshotProof(page);
    recordRetireCounts("retire-confirm", viewport.id, beforeConfirm, snapConfirm, 0);
    await assertRetireSecretsAbsent(
      page,
      `retire-confirm.${viewport.id}.no-synthetic-secrets`,
    );
    await captureState(page, viewport, "retire-confirm");

    // Same-ID replacement while confirmation is pending: the real Refresh
    // snapshot carries a new incarnation; pending confirmation must clear and
    // Remove must disable with the explanatory note, sending zero retire IPC.
    currentStep = "retire-replaced";
    const beforeReplaced = await snapshotProof(page);
    await page.evaluate(() => window.__VISUAL_PROOF__.control.replaceChosenRetireRow());
    await refreshAndWait("retire-replaced");
    await waitFor(
      async () => ((await rowMain(replacementName).count()) === 1 ? true : null),
      "retire-replaced-row-visible",
    );
    await waitFor(
      async () => ((await page.locator(".remove-confirm").count()) === 0 ? true : null),
      "retire-replaced-confirm-cleared",
    );
    await waitFor(
      async () => ((await removeUnavailable(replacementName).count()) === 1 ? true : null),
      "retire-replaced-remove-disabled",
    );
    await waitForText(page, REMOVE_UNAVAILABLE_NOTE, "retire-replaced-note");
    const disabledReplacement = removeUnavailable(replacementName);
    const replacementDetailName = (
      (await page.locator(".detail-name").textContent().catch(() => "")) ?? ""
    ).trim();
    const snapReplaced = await snapshotProof(page);
    recordCheck(
      `retire-replaced.${viewport.id}.stale-confirmation-cleared`,
      (await page.locator(".remove-confirm").count()) === 0 &&
        (await confirmGroup(chosenName).count()) === 0 &&
        (await confirmGroup(replacementName).count()) === 0,
    );
    recordCheck(
      `retire-replaced.${viewport.id}.disabled-explanatory-note`,
      (await disabledReplacement.isDisabled()) &&
        replacementDetailName === replacementName &&
        (await pageText(page)).includes(REMOVE_UNAVAILABLE_NOTE),
    );
    recordCheck(
      `retire-replaced.${viewport.id}.never-retargeted`,
      retireInvocationCount(snapReplaced.calls) === 0,
    );
    recordRetireCounts("retire-replaced", viewport.id, beforeReplaced, snapReplaced, 0);
    await recordControlInViewport(
      page,
      disabledReplacement,
      `retire-replaced.${viewport.id}.remove-in-viewport`,
    );
    await recordControlInViewport(
      page,
      unavailableNote,
      `retire-replaced.${viewport.id}.note-in-viewport`,
    );
    await assertRetireSecretsAbsent(
      page,
      `retire-replaced.${viewport.id}.no-synthetic-secrets`,
    );
    await captureState(page, viewport, "retire-replaced");

    // Restore the supported row and select it through its real row button so
    // its captured incarnation is rebound for the next proof.
    await page.evaluate(() => window.__VISUAL_PROOF__.control.resetRetireRows());
    await refreshAndWait("retire-reset-held");
    await waitFor(
      async () => ((await rowMain(chosenName).count()) === 1 ? true : null),
      "retire-reset-chosen-visible",
    );
    await rowMain(chosenName).click();
    await waitFor(
      async () => ((await removeEnabled(chosenName).count()) === 1 ? true : null),
      "retire-reset-remove-enabled",
    );

    // Held retirement: real Confirm click with the IPC held; one invocation,
    // row still visible, busy note, no enabled remove/confirm action.
    currentStep = "retire-held";
    await page.evaluate(() => window.__VISUAL_PROOF__.control.holdNextRetire());
    const beforeHeld = await snapshotProof(page);
    await openConfirm(chosenName, "retire-held");
    await confirmButton.click();
    await waitForText(page, REMOVE_BUSY_NOTE, "retire-held-busy");
    await waitHeldRetire(1, "retire-held-ipc");
    const enabledRemoveActionCount = await page
      .locator(".detail-actions button")
      .evaluateAll((buttons) =>
        buttons.filter((button) => {
          if (button.disabled) return false;
          const text = `${button.textContent ?? ""} ${button.getAttribute("aria-label") ?? ""}`;
          return /remove/i.test(text);
        }).length,
      );
    const snapHeld = await snapshotProof(page);
    recordCheck(
      `retire-held.${viewport.id}.row-still-visible-busy`,
      (await rowMain(chosenName).count()) === 1 &&
        (await busyNote.count()) === 1 &&
        enabledRemoveActionCount === 0,
    );
    await recordControlInViewport(
      page,
      busyNote,
      `retire-held.${viewport.id}.busy-in-viewport`,
    );
    recordRetireCounts("retire-held", viewport.id, beforeHeld, snapHeld, 1);
    await assertRetireSecretsAbsent(
      page,
      `retire-held.${viewport.id}.no-synthetic-secrets`,
    );
    await captureState(page, viewport, "retire-held");

    // Acknowledged receipt: release the held ACK and observe at least one
    // snapshot after the fixture ACK (the first such invocation is
    // fixture-tagged "post-ack-first-observed"). The tag shows timing
    // only: a concurrent scheduled poll could supply that first observed
    // read, so this does not prove the retire action issued it. The real
    // UI below shows the confirmed row removed, no retry/mutation.
    currentStep = "retire-acknowledged";
    const beforeAck = await snapshotProof(page);
    const beforePostAckFirstObserved = postAckFirstObservedCount(beforeAck.calls);
    await page.evaluate(() => window.__VISUAL_PROOF__.control.releaseHeldRetire("ack"));
    await waitHeldRetire(0, "retire-ack-released");
    // Barrier: wait until at least one snapshot has been observed after
    // the ACK (its first invocation was tagged) before trusting the
    // row-removal render below.
    await waitFor(async () => {
      const now = await snapshotProof(page);
      return postAckFirstObservedCount(now.calls) >= beforePostAckFirstObserved + 1
        ? true
        : null;
    }, "retire-ack-postack-first-observed");
    await waitFor(
      async () =>
        (await rowMain(chosenName).count()) === 0 &&
        (await page.locator("li.row").count()) === 1
          ? true
          : null,
      "retire-ack-row-removed",
    );
    await waitFor(
      async () => ((await page.locator(".conn-error").count()) === 0 ? true : null),
      "retire-ack-no-error",
    );
    const snapAck = await snapshotProof(page);
    recordCheck(
      `retire-acknowledged.${viewport.id}.acknowledged-receipt`,
      (await rowMain(chosenName).count()) === 0 &&
        (await page.locator("li.row").count()) === 1 &&
        (await page.locator("li.row").filter({ hasText: OTHER_QUEUE_NAME }).count()) === 1 &&
        (await page.locator(".conn-error").count()) === 0,
    );
    // At least one snapshot was observed after the fixture ACK: the first
    // such invocation carries the "post-ack-first-observed" tag. A
    // concurrent poll could have supplied that read, so this asserts
    // timing/observation only, not who issued the snapshot nor how many
    // snapshots followed in total.
    recordCheck(
      `retire-acknowledged.${viewport.id}.post-ack-first-observed`,
      postAckFirstObservedCount(snapAck.calls) >= beforePostAckFirstObserved + 1,
    );
    recordCheck(
      `retire-acknowledged.${viewport.id}.retire-invocation-total`,
      retireInvocationCount(snapAck.calls) === 1,
    );
    recordRetireCounts("retire-acknowledged", viewport.id, beforeAck, snapAck, 0);
    await assertRetireSecretsAbsent(
      page,
      `retire-acknowledged.${viewport.id}.no-synthetic-secrets`,
    );
    await captureState(page, viewport, "retire-acknowledged");

    // Missing legacy identity: restored row snapshot omits incarnation; real
    // Refresh + row selection must show disabled Remove with explanatory note.
    await page.evaluate(() => window.__VISUAL_PROOF__.control.resetRetireRows());
    await refreshAndWait("retire-reset-legacy");
    await waitFor(
      async () => ((await rowMain(chosenName).count()) === 1 ? true : null),
      "retire-legacy-reset-visible",
    );
    await rowMain(chosenName).click();
    await waitFor(
      async () => ((await removeEnabled(chosenName).count()) === 1 ? true : null),
      "retire-legacy-reset-enabled",
    );
    currentStep = "retire-legacy-missing";
    const beforeLegacy = await snapshotProof(page);
    await page.evaluate(() => window.__VISUAL_PROOF__.control.setChosenRetireIdentity("missing"));
    await refreshAndWait("retire-legacy-missing");
    await waitFor(
      async () => ((await removeUnavailable(chosenName).count()) === 1 ? true : null),
      "retire-legacy-missing-disabled",
    );
    await rowMain(chosenName).click();
    await waitForText(page, REMOVE_UNAVAILABLE_NOTE, "retire-legacy-missing-note");
    const disabledMissing = removeUnavailable(chosenName);
    const snapMissing = await snapshotProof(page);
    recordCheck(
      `retire-legacy-missing.${viewport.id}.disabled-explanatory-note`,
      (await disabledMissing.isDisabled()) &&
        (await removeEnabled(chosenName).count()) === 0 &&
        (await page.locator(".remove-confirm").count()) === 0 &&
        (await pageText(page)).includes(REMOVE_UNAVAILABLE_NOTE),
    );
    recordCheck(
      `retire-legacy-missing.${viewport.id}.zero-retire-ipc`,
      retireInvocationCount(snapMissing.calls) === 1 &&
        retireLabelCounts(snapMissing.calls).unsupported === 0,
    );
    recordRetireCounts("retire-legacy-missing", viewport.id, beforeLegacy, snapMissing, 0);
    await recordControlInViewport(
      page,
      disabledMissing,
      `retire-legacy-missing.${viewport.id}.remove-in-viewport`,
    );
    await recordControlInViewport(
      page,
      unavailableNote,
      `retire-legacy-missing.${viewport.id}.note-in-viewport`,
    );
    await assertRetireSecretsAbsent(
      page,
      `retire-legacy-missing.${viewport.id}.no-synthetic-secrets`,
    );
    await captureState(page, viewport, "retire-legacy-missing");

    currentStep = "retire-legacy-malformed";
    // Stale-state guard: in the preceding missing snapshot the chosen row
    // renders at its fixture speed and the malformed marker is absent, so
    // the marker wait below can only pass on the malformed render itself.
    recordCheck(
      `retire-legacy-malformed.${viewport.id}.missing-speed-baseline`,
      (await rowSpeedLabel(page, chosenName)) === CHOSEN_SPEED_LABEL &&
        CHOSEN_SPEED_LABEL !== MALFORMED_SPEED_LABEL,
    );
    const beforeMalformed = await snapshotProof(page);
    await page.evaluate(() => window.__VISUAL_PROOF__.control.setChosenRetireIdentity("malformed"));
    await refreshAndWait("retire-legacy-malformed");
    await waitFor(
      async () =>
        (await rowSpeedLabel(page, chosenName)) === MALFORMED_SPEED_LABEL ? true : null,
      "retire-legacy-malformed-rendered",
    );
    recordCheck(
      `retire-legacy-malformed.${viewport.id}.malformed-snapshot-rendered`,
      (await rowSpeedLabel(page, chosenName)) === MALFORMED_SPEED_LABEL,
    );
    await rowMain(chosenName).click();
    await waitForText(page, REMOVE_UNAVAILABLE_NOTE, "retire-legacy-malformed-note");
    const disabledMalformed = removeUnavailable(chosenName);
    const snapMalformed = await snapshotProof(page);
    recordCheck(
      `retire-legacy-malformed.${viewport.id}.disabled-explanatory-note`,
      (await disabledMalformed.isDisabled()) &&
        (await removeEnabled(chosenName).count()) === 0 &&
        (await page.locator(".remove-confirm").count()) === 0 &&
        (await pageText(page)).includes(REMOVE_UNAVAILABLE_NOTE),
    );
    recordCheck(
      `retire-legacy-malformed.${viewport.id}.zero-retire-ipc`,
      retireInvocationCount(snapMalformed.calls) === 1 &&
        retireLabelCounts(snapMalformed.calls).malformed === 0,
    );
    recordRetireCounts("retire-legacy-malformed", viewport.id, beforeMalformed, snapMalformed, 0);
    await recordControlInViewport(
      page,
      disabledMalformed,
      `retire-legacy-malformed.${viewport.id}.remove-in-viewport`,
    );
    await recordControlInViewport(
      page,
      unavailableNote,
      `retire-legacy-malformed.${viewport.id}.note-in-viewport`,
    );
    await assertRetireSecretsAbsent(
      page,
      `retire-legacy-malformed.${viewport.id}.no-synthetic-secrets`,
    );
    await captureState(page, viewport, "retire-legacy-malformed");

    // Restore supported selection for rejected/ambiguous backend replies.
    await page.evaluate(() => window.__VISUAL_PROOF__.control.resetRetireRows());
    await refreshAndWait("retire-reset-rejected");
    await waitFor(
      async () => ((await rowMain(chosenName).count()) === 1 ? true : null),
      "retire-rejected-reset-visible",
    );
    await rowMain(chosenName).click();
    await waitFor(
      async () => ((await removeEnabled(chosenName).count()) === 1 ? true : null),
      "retire-rejected-reset-enabled",
    );

    currentStep = "retire-rejected";
    const beforeRejected = await snapshotProof(page);
    await page.evaluate(() => window.__VISUAL_PROOF__.control.setNextRetireOutcome("reject"));
    await openConfirm(chosenName, "retire-rejected");
    await confirmButton.click();
    await waitForText(page, RETIRE_REJECTED_MESSAGE, "retire-rejected-message");
    await waitFor(
      async () => {
        const button = removeEnabled(chosenName);
        return (await button.count()) === 1 && !(await button.isDisabled()) ? true : null;
      },
      "retire-rejected-settled",
    );
    const snapRejected = await snapshotProof(page);
    const rejectedText = await pageText(page);
    const rejectedAlert = page.locator(".conn-error");
    recordCheck(
      `retire-rejected.${viewport.id}.safe-rejection-copy`,
      rejectedText.includes(RETIRE_REJECTED_MESSAGE) &&
        !rejectedText.includes(RETIRE_REJECTED_RAW_ERROR) &&
        (await rejectedAlert.count()) === 1 &&
        (await rejectedAlert.getAttribute("role")) === "alert" &&
        (await page.locator(".remove-confirm").count()) === 0 &&
        (await rowMain(chosenName).count()) === 1,
    );
    recordRetireCounts("retire-rejected", viewport.id, beforeRejected, snapRejected, 1);
    await assertRetireSecretsAbsent(
      page,
      `retire-rejected.${viewport.id}.no-synthetic-secrets`,
    );
    await captureState(page, viewport, "retire-rejected");

    // Ambiguous/invalid receipt: Outcome unconfirmed; row still present, no
    // automatic retry, no extra mutation, fixed unconfirmed copy only.
    currentStep = "retire-ambiguous";
    const beforeAmbiguous = await snapshotProof(page);
    await page.evaluate(() => window.__VISUAL_PROOF__.control.setNextRetireOutcome("ambiguous"));
    await openConfirm(chosenName, "retire-ambiguous");
    await confirmButton.click();
    await waitForText(page, RETIRE_UNCONFIRMED_MESSAGE, "retire-ambiguous-message");
    await waitFor(
      async () => {
        const button = removeEnabled(chosenName);
        return (await button.count()) === 1 && !(await button.isDisabled()) ? true : null;
      },
      "retire-ambiguous-settled",
    );
    const snapAmbiguous = await snapshotProof(page);
    const ambiguousText = await pageText(page);
    const ambiguousAlert = page.locator(".conn-error");
    recordCheck(
      `retire-ambiguous.${viewport.id}.unconfirmed-copy`,
      ambiguousText.includes(RETIRE_UNCONFIRMED_MESSAGE) &&
        !ambiguousText.includes("could not be confirmed in time") &&
        (await ambiguousAlert.count()) === 1 &&
        (await ambiguousAlert.getAttribute("role")) === "alert" &&
        (await page.locator(".remove-confirm").count()) === 0 &&
        (await rowMain(chosenName).count()) === 1,
    );
    recordCheck(
      `retire-ambiguous.${viewport.id}.retire-invocation-total`,
      retireInvocationCount(snapAmbiguous.calls) === 3,
    );
    recordRetireCounts("retire-ambiguous", viewport.id, beforeAmbiguous, snapAmbiguous, 1);
    await assertRetireSecretsAbsent(
      page,
      `retire-ambiguous.${viewport.id}.no-synthetic-secrets`,
    );
    await captureState(page, viewport, "retire-ambiguous");

    // Held retirement across real Disconnect + Start bundled daemon: clear the
    // prior error with a real Refresh first (so a stale prior message cannot
    // masquerade as a reconnect notice), hold retire, reconnect (fixture
    // bumps snapshot/frontend epoch), assert + screenshot the reconnect
    // uncertainty notice, dismiss it via its real button, and only then
    // release the late ACK (see tail below).
    await page.evaluate(() => window.__VISUAL_PROOF__.control.resetRetireRows());
    await refreshAndWait("retire-reset-reconnect");
    await waitFor(
      async () => ((await rowMain(chosenName).count()) === 1 ? true : null),
      "retire-reconnect-reset-visible",
    );
    await rowMain(chosenName).click();
    await waitFor(
      async () => ((await removeEnabled(chosenName).count()) === 1 ? true : null),
      "retire-reconnect-reset-enabled",
    );
    await waitFor(async () => {
      const text = await pageText(page);
      return !text.includes(RETIRE_UNCONFIRMED_MESSAGE) &&
        !text.includes(RETIRE_REJECTED_MESSAGE) &&
        (await page.locator(".conn-error").count()) === 0
        ? true
        : null;
    }, "retire-reconnect-prior-error-cleared");

    currentStep = "retire-reconnect";
    const beforeReconnectHeld = await snapshotProof(page);
    await page.evaluate(() => window.__VISUAL_PROOF__.control.holdNextRetire());
    await openConfirm(chosenName, "retire-reconnect");
    await confirmButton.click();
    await waitForText(page, REMOVE_BUSY_NOTE, "retire-reconnect-busy");
    await waitHeldRetire(1, "retire-reconnect-held");
    const snapReconnectHeld = await snapshotProof(page);
    recordRetireCounts("retire-reconnect-held", viewport.id, beforeReconnectHeld, snapReconnectHeld, 1);

    await page.getByRole("button", { name: "Disconnect", exact: true }).click();
    await waitFor(async () => {
      const badge = await page.locator(".conn-badge").textContent().catch(() => "");
      return badge?.includes("Offline") ? badge : null;
    }, "retire-reconnect-offline");
    await waitHeldRetire(1, "retire-reconnect-held-persists");
    await page.getByRole("button", { name: "Start bundled daemon", exact: true }).click();
    await waitFor(async () => {
      const badge = await page.locator(".conn-badge").textContent().catch(() => "");
      return badge?.includes("Connected") ? badge : null;
    }, "retire-reconnect-connected");
    await waitFor(
      async () => ((await rowMain(chosenName).count()) === 1 ? true : null),
      "retire-reconnect-row-visible",
    );
    await waitFor(
      async () => ((await removeEnabled(chosenName).count()) === 1 ? true : null),
      "retire-reconnect-remove-enabled",
    );
    const snapReconnectConnected = await snapshotProof(page);
    recordCheck(
      `retire-reconnect.${viewport.id}.no-retry-on-reconnect`,
      retireInvocationCount(snapReconnectConnected.calls) === 4,
    );
    recordRetireCounts("retire-reconnect-online", viewport.id, snapReconnectHeld, snapReconnectConnected, 0);

    // The uncertainty notice is recorded at the epoch change while the
    // retire IPC is still held, so it (and its Dismiss control) is asserted
    // and screenshotted BEFORE dismissal and BEFORE the late ACK release.
    // The screenshot therefore keeps the previous notice-visible state; the
    // late-ACK effect is proven by the post-dismissal assertions below.
    await waitForText(page, RETIRE_RECONNECT_NOTICE, "retire-reconnect-notice");
    await waitHeldRetire(1, "retire-reconnect-held-before-dismissal");
    const reconnectText = await pageText(page);
    const snapReconnectPreAck = await snapshotProof(page);
    const reconnectNotice = page
      .locator(".bulk-uncertain-text")
      .filter({ hasText: RETIRE_RECONNECT_NOTICE });
    const reconnectDismiss = page.getByRole("button", {
      name: RETIRE_RECONNECT_DISMISS_LABEL,
      exact: true,
    });
    recordCheck(
      `retire-reconnect.${viewport.id}.row-not-retargeted-or-removed`,
      (await rowMain(chosenName).count()) === 1 &&
        ((await page.locator(".detail-name").textContent().catch(() => "")) ?? "").trim() ===
          chosenName &&
        retireInvocationCount(snapReconnectPreAck.calls) === 4 &&
        (await page.locator(".conn-error").count()) === 0,
    );
    recordRetireCounts("retire-reconnect", viewport.id, snapReconnectConnected, snapReconnectPreAck, 0);
    await assertRetireSecretsAbsent(
      page,
      `retire-reconnect.${viewport.id}.no-synthetic-secrets`,
    );
    await captureState(page, viewport, "retire-reconnect");
    recordCheck(
      `retire-reconnect.${viewport.id}.explicit-uncertainty-notice`,
      reconnectText.includes(RETIRE_RECONNECT_NOTICE) &&
        (await reconnectNotice.count()) === 1 &&
        (await reconnectNotice.getAttribute("role")) === "status",
    );
    recordCheck(
      `retire-reconnect.${viewport.id}.dismiss-control-accessible`,
      (await reconnectDismiss.count()) === 1 &&
        !(await reconnectDismiss.isDisabled()),
    );
    await recordControlInViewport(
      page,
      reconnectNotice,
      `retire-reconnect.${viewport.id}.notice-in-viewport`,
    );
    await recordControlInViewport(
      page,
      reconnectDismiss,
      `retire-reconnect.${viewport.id}.dismiss-in-viewport`,
    );

    // Dismissal first: the real Dismiss button clears only the local notice.
    const beforeDismissal = await snapshotProof(page);
    await reconnectDismiss.click();
    await waitFor(async () => {
      const text = await pageText(page);
      return !text.includes(RETIRE_RECONNECT_NOTICE) &&
        (await reconnectNotice.count()) === 0 &&
        (await reconnectDismiss.count()) === 0
        ? true
        : null;
    }, "retire-reconnect-dismissed-notice");
    const snapDismissed = await snapshotProof(page);
    recordCheck(
      `retire-reconnect-dismissed.${viewport.id}.notice-cleared-locally`,
      retireInvocationCount(snapDismissed.calls) === 4 &&
        (await rowMain(chosenName).count()) === 1,
    );
    recordRetireCounts("retire-reconnect-dismissed", viewport.id, beforeDismissal, snapDismissed, 0);
    await assertRetireSecretsAbsent(
      page,
      `retire-reconnect-dismissed.${viewport.id}.no-synthetic-secrets`,
    );

    // Late ACK after dismissal: released only now, fenced by the changed
    // epoch. A real Refresh + rendered-snapshot barrier then proves a fresh
    // render resurrects neither the notice nor a retirement, and the row
    // is neither removed nor retargeted.
    const beforeLateAck = await snapshotProof(page);
    await page.evaluate(() => window.__VISUAL_PROOF__.control.releaseHeldRetire("ack"));
    await waitHeldRetire(0, "retire-reconnect-late-ack-released");
    await refreshAndWait("retire-reconnect-late-ack");
    const snapReconnect = await snapshotProof(page);
    const lateAckText = await pageText(page);
    recordCheck(
      `retire-reconnect-late-ack.${viewport.id}.no-resurrection-no-new-retirement`,
      !lateAckText.includes(RETIRE_RECONNECT_NOTICE) &&
        (await reconnectNotice.count()) === 0 &&
        (await reconnectDismiss.count()) === 0 &&
        (await rowMain(chosenName).count()) === 1 &&
        ((await page.locator(".detail-name").textContent().catch(() => "")) ?? "").trim() ===
          chosenName &&
        retireInvocationCount(snapReconnect.calls) === 4 &&
        (await page.locator(".conn-error").count()) === 0,
    );
    recordRetireCounts("retire-reconnect-late-ack", viewport.id, beforeLateAck, snapReconnect, 0);
    await assertRetireSecretsAbsent(
      page,
      `retire-reconnect-late-ack.${viewport.id}.no-synthetic-secrets`,
    );

    retireByViewport[viewport.id] = {
      commands: commandCounts(snapReconnect.calls),
      retireLabels: retireLabelCounts(snapReconnect.calls),
      rows: QUEUE_ROWS.length,
    };
  } catch (failure) {
    // No failure screenshot is written: the rendered page may contain
    // forbidden synthetic tokens/ids. Bounded sanitized diagnostics.json
    // (written by main) is the only failure record.
    throw failure;
  } finally {
    // Best-effort: settle any held mock IPC so no promise outlives the page.
    await page
      .evaluate(() => {
        window.__VISUAL_PROOF__?.control.settleAllHeld();
      })
      .catch(() => {});
    await context.close();
  }
}

function reportContainsSyntheticSecret(json) {
  return REPORT_FORBIDDEN_VALUES.some((value) => json.includes(value));
}

function writeManifest(ok) {
  const manifest = {
    schema: 1,
    ok,
    generatedBy: "scripts/admission-status-visual/capture.mjs",
    viewports: VIEWPORTS.map((v) => ({ id: v.id, width: v.width, height: v.height })),
    screenshots,
    checks,
    overflowPxByState: overflowByState,
    ipcByViewport,
    queuePauseByViewport,
    retireByViewport,
    noSecretAssertions: checks.filter(
      (c) => c.pass && c.id.includes("no-ambiguous-shown"),
    ).length,
    externalRequestsBlocked: externalBlocked,
    consoleErrors: consoleErrorCount,
    pageErrors: pageErrorCount,
  };
  const json = JSON.stringify(manifest, null, 2);
  if (reportContainsSyntheticSecret(json)) {
    throw new ProofFailure("manifest:no-secrets", "manifest leaked a synthetic secret value");
  }
  fs.writeFileSync(path.join(OUT_DIR, "manifest.json"), `${json}\n`);
  return manifest;
}

function writeDiagnostics(failure) {
  const diagnostics = {
    schema: 1,
    ok: false,
    step: currentStep,
    viewport: currentViewport,
    failedCheck: failure?.checkId ?? "unknown",
    controlGeometry: lastControlGeometry,
    toggleDiagnostics:
      lastToggleDiagnostics === null
        ? null
        : {
            label:
              typeof lastToggleDiagnostics.label === "string" &&
              TOGGLE_LABEL_RE.test(lastToggleDiagnostics.label)
                ? lastToggleDiagnostics.label
                : "unsupported",
            geometry: lastToggleDiagnostics.geometry === true,
            visible: lastToggleDiagnostics.visible === true,
            enabled: lastToggleDiagnostics.enabled === true,
            viewport: lastToggleDiagnostics.viewport === true,
            hitTarget: lastToggleDiagnostics.hitTarget === true,
            scroll: TOGGLE_ACTION_OUTCOMES.has(lastToggleDiagnostics.scroll)
              ? lastToggleDiagnostics.scroll
              : "other",
            click: TOGGLE_ACTION_OUTCOMES.has(lastToggleDiagnostics.click)
              ? lastToggleDiagnostics.click
              : "other",
          },
    checksPassed: checks.filter((c) => c.pass).length,
    checksFailed: checks.filter((c) => !c.pass).map((c) => c.id),
    overflowPxByState: overflowByState,
    ipcByViewport,
    queuePauseByViewport,
    retireByViewport,
    screenshotCount: screenshots.length,
    externalRequestsBlocked: externalBlocked,
    consoleErrors: consoleErrorCount,
    pageErrors: pageErrorCount,
  };
  let json = JSON.stringify(diagnostics, null, 2);
  if (reportContainsSyntheticSecret(json)) {
    // Fixed-schema redaction: never write sensitive URLs, synthetic tokens/ids,
    // or raw error detail into diagnostics even if a future failure id leaks.
    json = JSON.stringify(
      {
        schema: 1,
        ok: false,
        step: "redacted",
        viewport: currentViewport,
        failedCheck: "redacted:synthetic-value",
        controlGeometry: null,
        toggleDiagnostics: null,
        checksPassed: 0,
        checksFailed: [],
        overflowPxByState: {},
        ipcByViewport: {},
        queuePauseByViewport: {},
        retireByViewport: {},
        screenshotCount: 0,
        externalRequestsBlocked: externalBlocked,
        consoleErrors: consoleErrorCount,
        pageErrors: pageErrorCount,
      },
      null,
      2,
    );
  }
  fs.writeFileSync(path.join(OUT_DIR, "diagnostics.json"), `${json}\n`);
}

async function main() {
  let server = null;
  let browser = null;
  try {
    server = await startServer();
    browser = await chromium.launch({ args: ["--no-sandbox"] });
    for (const viewport of VIEWPORTS) {
      currentViewport = viewport.id;
      currentStep = "collision-privacy";
      await runCollisionPrivacyViewport(browser, viewport);
      currentStep = "selected-removal";
      await runSelectedRemovalTracer(browser, viewport);
      currentStep = "selected-remove-requesting";
      await runSelectedRemovalOutcomes(browser, viewport);
      await runViewport(browser, viewport);
      currentStep = "queue-normal";
      await runQueueViewport(browser, viewport);
      currentStep = "reveal-hidden";
      await runRevealViewport(browser, viewport);
      currentStep = "retire-selected";
      await runRetireViewport(browser, viewport);
    }
    recordCheck("global.external-requests-zero", externalBlocked === 0);
    recordCheck(
      "fixture.retire-synthetic-assumptions",
      QUEUE_ROWS.length === 2 &&
        Boolean(CHOSEN_QUEUE_ROW?.incarnation) &&
        Boolean(OTHER_QUEUE_ROW?.incarnation) &&
        Boolean(RETIRE_REPLACEMENT_NAME) &&
        Boolean(RETIRE_REPLACEMENT_INCARNATION) &&
        Boolean(RETIRE_MALFORMED_INCARNATION) &&
        RETIRE_MALFORMED_SPEED_BPS >= 1_000_000 &&
        RETIRE_MALFORMED_SPEED_BPS < 1_000_000_000 &&
        MALFORMED_SPEED_LABEL !== CHOSEN_SPEED_LABEL &&
        Boolean(RETIRE_REJECTED_RAW_ERROR),
    );
    const allCommands = [
      ...Object.values(ipcByViewport).flatMap((v) => Object.keys(v.commands)),
      ...Object.values(queuePauseByViewport).flatMap((v) => Object.keys(v.commands)),
      ...Object.values(retireByViewport).flatMap((v) => Object.keys(v.commands)),
    ];
    recordCheck(
      "global.no-unexpected-commands",
      allCommands.filter((c) => c.startsWith("unexpected:")).length === 0,
    );
    recordCheck(
      "global.no-delete-commands",
      allCommands.filter((c) => /delete|remove/.test(c)).length === 0,
    );
    recordCheck(
      "global.admission-correlated",
      Object.values(ipcByViewport).every(
        (v) =>
          v.admission.addUnmatched === 0 &&
          v.admission.checkUnmatched === 0 &&
          v.admission.releaseUnmatched === 0,
      ),
    );
    recordCheck(
      "global.queue-pause-only-chosen",
      Object.keys(queuePauseByViewport).length === VIEWPORTS.length &&
        Object.values(queuePauseByViewport).every(
          (v) =>
            v.rows === 2 &&
            v.pauseLabels?.chosen === 1 &&
            v.pauseLabels?.other === 0 &&
            v.pauseLabels?.unknown === 0,
        ),
    );
    recordCheck(
      "global.retire-exact-chosen-invocations",
      Object.keys(retireByViewport).length === VIEWPORTS.length &&
        Object.values(retireByViewport).every(
          (v) =>
            v.rows === 2 &&
            v.commands?.retire_from_queue_snapshot === 4 &&
            v.retireLabels?.chosen === 4 &&
            v.retireLabels?.other === 0 &&
            v.retireLabels?.["stale-token"] === 0 &&
            v.retireLabels?.["stale-epoch"] === 0 &&
            v.retireLabels?.unsupported === 0 &&
            v.retireLabels?.malformed === 0 &&
            v.retireLabels?.missing === 0 &&
            v.retireLabels?.unknown === 0,
        ),
    );
    writeManifest(true);
  } catch (failure) {
    // Fixed-schema diagnostics only: no URLs, args, tokens, ids, or raw
    // page text.
    try {
      writeDiagnostics(failure);
    } catch {
      // Diagnostics are best-effort; the exit code still reports failure.
    }
    try {
      writeManifest(false);
    } catch {
      // A manifest leak/self-check failure must not mask the original error.
    }
    console.error(JSON.stringify({ ok: false, failedCheck: failure?.checkId ?? "unknown", step: currentStep, viewport: currentViewport }));
    process.exitCode = 1;
  } finally {
    if (browser) await browser.close().catch(() => {});
    await stopServer(server);
  }
}

await main();
