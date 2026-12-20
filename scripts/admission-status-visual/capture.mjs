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
// At every step the proof asserts, from IPC counts only: checks never add
// or delete, dismiss releases only on the live connection, check/release
// ids match the issued reservation, and the ambiguous sample value never
// appears on the page or in the draft. The visible caveats are asserted
// verbatim too: status checks are historical advisories that cannot prove
// this attempt, the warning cannot identify which saved link it belongs
// to and must not be used to resend, and checking never retries, adds, or
// deletes. After the local dismissal the only notice is gone, so the
// product's focus fallback lands on the Add input; that landing is
// observed (activeElement), never performed by this script.
//
// Outputs (CI artifact only): PNG screenshots, manifest.json (names,
// viewports, and bounded counts only — never URLs, args, tokens, page
// text, or admission ids), and on failure a fixed-schema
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

const VIEWPORTS = [
  { id: "desktop", width: 1280, height: 800, isMobile: false, hasTouch: false },
  { id: "phone390", width: 390, height: 844, isMobile: true, hasTouch: true },
];

fs.mkdirSync(OUT_DIR, { recursive: true });

const checks = [];
const screenshots = [];
const overflowByState = {};
const ipcByViewport = {};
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
      name: /^Check status for admission warning 1, saved link not identified$/,
    });
    const dismissButton = page.getByRole("button", {
      name: /^Dismiss admission warning 1, saved link not identified$/,
    });
    await page.locator("#add-url").fill(SAMPLE.ambiguous);
    await addForm.locator('button[type="submit"]').click();
    await waitForText(
      page,
      "Outcome unclear. This warning cannot identify which saved link it belongs to and must not be used alone to resend. Check status does not retry, add, or delete anything.",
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
    // advisories only, no identified saved link, never a resend authority.
    const ambiguousText = await pageText(page);
    recordCheck(
      `ambiguous.${viewport.id}.historical-advisory-caveat`,
      ambiguousText.includes(
        "Status checks are historical advisories: a matching daemon record may belong to an earlier attempt and cannot prove this attempt was admitted, is running, or that the file is safe.",
      ),
    );
    // .admission-meta has text-transform: uppercase in App.svelte, so
    // body.innerText renders "ATTEMPT 1 · SAVED LINK NOT IDENTIFIED";
    // assert the exact DOM label through textContent instead (as the
    // .conn-badge checks above already do). The other two caveats are in
    // .add-feedback/.admission-status, and every later checking/intent/
    // committed/inconclusive/dismissal/unavailable status or error also
    // uses .admission-status/.conn-error/.add-feedback — none of those
    // classes has text-transform, so their innerText checks stay exact.
    const admissionMetaText = (
      (await page.locator(".admission-meta").textContent().catch(() => "")) ?? ""
    ).trim();
    recordCheck(
      `ambiguous.${viewport.id}.uncertain-association-caveat`,
      admissionMetaText === "Attempt 1 · saved link not identified" &&
        ambiguousText.includes(
          "This warning cannot identify which saved link it belongs to and must not be used on its own to resend anything;",
        ) &&
        ambiguousText.includes("must not be used alone to resend"),
    );
    recordCheck(
      `ambiguous.${viewport.id}.no-retry-add-delete-caveat`,
      ambiguousText.includes("Check status never retries, adds, or deletes.") &&
        ambiguousText.includes("Check status does not retry, add, or delete anything."),
    );
    recordCheck(
      `ambiguous.${viewport.id}.separate-restore-only-caveat`,
      ambiguousText.includes(
        "unconfirmed links stay separate and are restored only through the explicit Restore confirmation.",
      ),
    );
    await assertAmbiguousAbsent(page, `ambiguous.${viewport.id}.no-ambiguous-shown`);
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
        !body.includes("Status checks are historical advisories") &&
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
    json.includes("01234567-89ab")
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
    }
    recordCheck("global.external-requests-zero", externalBlocked === 0);
    const allCommands = Object.values(ipcByViewport).flatMap((v) => Object.keys(v.commands));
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
