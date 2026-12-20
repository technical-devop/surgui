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
// text, or admission/queue ids), and on failure a fixed-schema
// diagnostics.json plus a failure screenshot.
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
let externalBlocked = 0;
let consoleErrorCount = 0;
let pageErrorCount = 0;
let currentStep = "startup";
let currentViewport = "none";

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
    try {
      const file = `failure-${viewport.id}-${currentStep}.png`;
      await page.screenshot({ path: path.join(OUT_DIR, file), fullPage: true });
      const bytes = fs.statSync(path.join(OUT_DIR, file)).size;
      screenshots.push({ file, state: currentStep, viewport: viewport.id, width: viewport.width, height: viewport.height, bytes });
    } catch {
      // Page may already be gone; diagnostics.json is the fixed record.
    }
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
      resultText.includes("Acknowledged means requested, not necessarily paused.") &&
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
    try {
      const file = `failure-${viewport.id}-${currentStep}.png`;
      await page.screenshot({ path: path.join(OUT_DIR, file), fullPage: true });
      const bytes = fs.statSync(path.join(OUT_DIR, file)).size;
      screenshots.push({ file, state: currentStep, viewport: viewport.id, width: viewport.width, height: viewport.height, bytes });
    } catch {
      // Page may already be gone; diagnostics.json is the fixed record.
    }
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
    try {
      const file = `failure-${viewport.id}-${currentStep}.png`;
      await page.screenshot({ path: path.join(OUT_DIR, file), fullPage: true });
      const bytes = fs.statSync(path.join(OUT_DIR, file)).size;
      screenshots.push({ file, state: currentStep, viewport: viewport.id, width: viewport.width, height: viewport.height, bytes });
    } catch {
      // Page may already be gone; diagnostics.json is the fixed record.
    }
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
    noSecretAssertions: checks.filter(
      (c) => c.pass && c.id.includes("no-ambiguous-shown"),
    ).length,
    externalRequestsBlocked: externalBlocked,
    consoleErrors: consoleErrorCount,
    pageErrors: pageErrorCount,
  };
  const json = JSON.stringify(manifest, null, 2);
  if (
    (AMBIGUOUS_SIGNATURE && json.includes(AMBIGUOUS_SIGNATURE)) ||
    json.includes("signature=") ||
    json.includes("Bearer") ||
    json.includes("01234567-89ab") ||
    QUEUE_IDS.some((id) => id && json.includes(id))
  ) {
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
    checksPassed: checks.filter((c) => c.pass).length,
    checksFailed: checks.filter((c) => !c.pass).map((c) => c.id),
    overflowPxByState: overflowByState,
    ipcByViewport,
    queuePauseByViewport,
    screenshotCount: screenshots.length,
    externalRequestsBlocked: externalBlocked,
    consoleErrors: consoleErrorCount,
    pageErrors: pageErrorCount,
  };
  fs.writeFileSync(path.join(OUT_DIR, "diagnostics.json"), `${JSON.stringify(diagnostics, null, 2)}\n`);
}

async function main() {
  let server = null;
  let browser = null;
  try {
    server = await startServer();
    browser = await chromium.launch({ args: ["--no-sandbox"] });
    for (const viewport of VIEWPORTS) {
      currentViewport = viewport.id;
      currentStep = "initial";
      await runViewport(browser, viewport);
      currentStep = "queue-normal";
      await runQueueViewport(browser, viewport);
      currentStep = "reveal-hidden";
      await runRevealViewport(browser, viewport);
    }
    recordCheck("global.external-requests-zero", externalBlocked === 0);
    const allCommands = [
      ...Object.values(ipcByViewport).flatMap((v) => Object.keys(v.commands)),
      ...Object.values(queuePauseByViewport).flatMap((v) => Object.keys(v.commands)),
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
