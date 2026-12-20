// CI-only browser proof for batch recovery in the REAL App.svelte +
// REAL NativeQueueController. The only fake is the Tauri IPC seam
// (fixtures/tauri-core.ts, aliased by vite.visual.config.ts): synthetic
// label-based answers, no daemon, no files, no external network.
//
// What it proves, per viewport (desktop + 390px phone):
//   initial  connected, empty draft, no unconfirmed notice
//   notice   mixed batch result (Accepted / Invalid / Unconfirmed /
//            Not attempted); draft holds ONLY the recoverable unsent lines;
//            the uncertain signed URL appears nowhere (redacted label only)
//   confirm  warning shown; draft unchanged; zero add IPC during the step
//   cancel   warning gone, notice kept, draft unchanged, zero add IPC
//   restored confirm inserts the signed line before the first
//            still-present later tail line (invalid, uncertain, tail,
//            draftExtra); still zero add IPC; the explicit resubmit
//            then sends each expected line exactly once (invalid
//            line never sent)
//
// Outputs (CI artifact only): PNG screenshots, manifest.json (counts and
// labels only — never URLs, args, tokens, or page text), and on failure a
// fixed-schema diagnostics.json plus a failure screenshot.
import { spawn } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { chromium } from "playwright";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(HERE, "..", "..");
const OUT_DIR =
  process.env.VISUAL_PROOF_OUT ?? path.join(REPO_ROOT, "artifacts", "batch-recovery-visual");
const HOST = "127.0.0.1";
const PORT = 1420;
const PROOF_URL = `http://${HOST}:${PORT}/scripts/batch-recovery-visual/proof.html`;
const SERVER_READY_TIMEOUT_MS = 30_000;
const WAIT_TIMEOUT_MS = 15_000;

const SAMPLE = JSON.parse(
  fs.readFileSync(path.join(HERE, "fixtures", "sample.json"), "utf8"),
);
const UNCERTAIN_SIGNATURE = SAMPLE.uncertain.split("?signature=")[1] ?? "";
const ALL_SIGNATURES = Object.values(SAMPLE).map((url) => url.split("signature=")[1] ?? "");

const VIEWPORTS = [
  { id: "desktop", width: 1280, height: 800, isMobile: false, hasTouch: false },
  { id: "phone390", width: 390, height: 844, isMobile: true, hasTouch: true },
];

fs.mkdirSync(OUT_DIR, { recursive: true });

const checks = [];
const screenshots = [];
const overflowByState = {};
const ipcTotals = { commands: {}, addLabels: {} };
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

function addLabelCounts(calls, fromIndex = 0) {
  const counts = {};
  for (const call of calls.slice(fromIndex)) {
    if (call.command.startsWith("add_")) counts[call.label] = (counts[call.label] ?? 0) + 1;
  }
  return counts;
}

function commandCounts(calls) {
  const counts = {};
  for (const call of calls) counts[call.command] = (counts[call.command] ?? 0) + 1;
  return counts;
}

async function textareaValue(page) {
  return page.locator("#add-url").inputValue();
}

async function pageText(page) {
  return page.evaluate(() => document.body?.innerText ?? "");
}

async function assertUncertainAbsent(page, checkId) {
  const text = await pageText(page);
  const value = await textareaValue(page);
  recordCheck(
    checkId,
    !text.includes(SAMPLE.uncertain) &&
      !value.includes(SAMPLE.uncertain) &&
      !text.includes(UNCERTAIN_SIGNATURE) &&
      !value.includes(UNCERTAIN_SIGNATURE),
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
      `initial.${viewport.id}.no-unconfirmed-notice`,
      !(await pageText(page)).includes("kept separately from the editor"),
    );
    await captureState(page, viewport, "initial");

    const batchInput = [SAMPLE.accepted, SAMPLE.invalid, SAMPLE.uncertain, SAMPLE.tail].join("\n");
    const addForm = page.locator('section[aria-label="Add downloads"]').locator("form").first();
    const submitBatchAction = async () => {
      await page.locator("#add-url").fill(batchInput);
      await addForm.locator('button[type="submit"]').click();
    };
    await submitBatchAction();
    await waitFor(async () => {
      const text = await pageText(page);
      return text.includes("1 unconfirmed link kept separately from the editor.") ? text : null;
    }, "unconfirmed-notice");
    await waitFor(async () => {
      const value = await textareaValue(page);
      const expected = `${SAMPLE.invalid}\n${SAMPLE.tail}`;
      return value === expected ? value : null;
    }, "recoverable-draft");

    const text = await pageText(page);
    recordCheck(
      `notice.${viewport.id}.mixed-results`,
      ["Accepted", "Invalid", "Unconfirmed", "Not attempted"].every((label) =>
        text.toLowerCase().includes(label.toLowerCase()),
      ),
    );
    recordCheck(
      `notice.${viewport.id}.uncertain-redacted`,
      text.includes("uncertain.iso?redacted"),
    );
    await assertUncertainAbsent(page, `notice.${viewport.id}.no-uncertain-shown`);
    let calls = await proofCalls(page);
    recordCheck(`notice.${viewport.id}.calls-present`, Array.isArray(calls));
    const initialAdds = addLabelCounts(calls);
    recordCheck(
      `notice.${viewport.id}.initial-adds`,
      initialAdds.accepted === 1 && initialAdds.uncertain === 1 &&
        (initialAdds.tail ?? 0) === 0 && (initialAdds.invalid ?? 0) === 0 &&
        (initialAdds.draftExtra ?? 0) === 0,
    );
    await captureState(page, viewport, "notice");

    // Preserve an existing draft: type one more line while the notice shows.
    await page.locator("#add-url").click();
    await page.keyboard.press("Control+End");
    await page.keyboard.type(`\n${SAMPLE.draftExtra}`);
    const draftPreserved = `${SAMPLE.invalid}\n${SAMPLE.tail}\n${SAMPLE.draftExtra}`;
    await waitFor(async () => {
      const value = await textareaValue(page);
      return value === draftPreserved ? value : null;
    }, "draft-extra-typed");
    const addsBeforeConfirm = (await proofCalls(page)).filter((c) => c.command.startsWith("add_")).length;

    await page.getByRole("button", { name: "Restore unconfirmed links", exact: true }).click();
    await waitFor(async () => {
      const body = await pageText(page);
      return body.includes(
        "These may already have been added; restoring can lead to duplicates. Restoring only places the links in the editor; it does not submit them.",
      )
        ? body
        : null;
    }, "restore-warning");
    recordCheck(
      `confirm.${viewport.id}.draft-unchanged`,
      (await textareaValue(page)) === draftPreserved,
    );
    await assertUncertainAbsent(page, `confirm.${viewport.id}.no-uncertain-shown`);
    calls = await proofCalls(page);
    recordCheck(
      `confirm.${viewport.id}.no-post`,
      calls.filter((c) => c.command.startsWith("add_")).length === addsBeforeConfirm,
    );
    await captureState(page, viewport, "confirm");

    await page.getByRole("button", { name: "Cancel", exact: true }).click();
    await waitFor(async () => {
      const body = await pageText(page);
      return body.includes("1 unconfirmed link kept separately from the editor.") &&
        !body.includes("restoring can lead to duplicates")
        ? body
        : null;
    }, "cancel-restores-notice");
    recordCheck(
      `cancel.${viewport.id}.draft-unchanged`,
      (await textareaValue(page)) === draftPreserved,
    );
    await assertUncertainAbsent(page, `cancel.${viewport.id}.no-uncertain-shown`);
    calls = await proofCalls(page);
    recordCheck(
      `cancel.${viewport.id}.no-post`,
      calls.filter((c) => c.command.startsWith("add_")).length === addsBeforeConfirm,
    );
    await captureState(page, viewport, "cancel");

    const addsBeforeRestore = calls.filter((c) => c.command.startsWith("add_")).length;
    await page.getByRole("button", { name: "Restore unconfirmed links", exact: true }).click();
    await page.getByRole("button", { name: "Confirm restore", exact: true }).click();
    const expectedRestored = `${SAMPLE.invalid}\n${SAMPLE.uncertain}\n${SAMPLE.tail}\n${SAMPLE.draftExtra}`;
    await waitFor(async () => {
      const value = await textareaValue(page);
      return value === expectedRestored ? value : null;
    }, "restored-draft");
    recordCheck(
      `restored.${viewport.id}.draft-preserved`,
      (await textareaValue(page)) === expectedRestored,
    );
    calls = await proofCalls(page);
    recordCheck(
      `restored.${viewport.id}.no-post`,
      calls.filter((c) => c.command.startsWith("add_")).length === addsBeforeRestore,
    );
    await captureState(page, viewport, "restored");

    // The actual action later: resubmit the restored draft. The invalid line
    // is never sent; every valid line is invoked exactly once by this action.
    const resubmitStart = (await proofCalls(page)).length;
    await addForm.locator('button[type="submit"]').click();
    await waitFor(async () => {
      const value = await textareaValue(page);
      return value === SAMPLE.invalid ? value : null;
    }, "resubmit-settles");
    calls = await proofCalls(page);
    const resubmitAdds = addLabelCounts(calls, resubmitStart);
    recordCheck(
      `resubmit.${viewport.id}.expected-once`,
      resubmitAdds.tail === 1 && resubmitAdds.draftExtra === 1 && resubmitAdds.uncertain === 1 &&
        (resubmitAdds.invalid ?? 0) === 0 && (resubmitAdds.accepted ?? 0) === 0,
    );
    const allAdds = addLabelCounts(calls);
    recordCheck(
      `resubmit.${viewport.id}.uncertain-total`,
      allAdds.uncertain === 2 && (allAdds.invalid ?? 0) === 0,
    );

    ipcTotals.commands = commandCounts(calls);
    ipcTotals.addLabels = allAdds;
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
    await context.close();
  }
}

function writeManifest(ok) {
  const manifest = {
    schema: 1,
    ok,
    generatedBy: "scripts/batch-recovery-visual/capture.mjs",
    viewports: VIEWPORTS.map((v) => ({ id: v.id, width: v.width, height: v.height })),
    screenshots,
    checks,
    overflowPxByState: overflowByState,
    ipc: ipcTotals,
    externalRequestsBlocked: externalBlocked,
    consoleErrors: consoleErrorCount,
    pageErrors: pageErrorCount,
  };
  const json = JSON.stringify(manifest, null, 2);
  for (const signature of ALL_SIGNATURES) {
    if (signature && json.includes(signature)) {
      throw new ProofFailure("manifest:no-secrets", "manifest leaked a sample signature value");
    }
  }
  if (json.includes("signature=") || json.includes("Bearer")) {
    throw new ProofFailure("manifest:no-secrets", "manifest contains forbidden marker text");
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
    const unexpected = Object.keys(ipcTotals.commands).filter((c) => c.startsWith("unexpected:"));
    recordCheck("global.no-unexpected-commands", unexpected.length === 0);
    writeManifest(true);
  } catch (failure) {
    // Fixed-schema diagnostics only: no URLs, args, tokens, or raw page text.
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
