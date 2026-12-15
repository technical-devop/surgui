// integrated-queue-visual.mjs
//
// CI-ONLY visual proof for the actual integrated QueueScreen sample mode.
// No app UI edits. No synthetic images: every PNG is actual Chromium pixels
// via Playwright. Fails (exit 1, no PNG for the failing state) when any
// required selector/state/assertion is missing instead of faking a pass.
//
// Scope (this branch only):
//   - Production App default browser sample (no ?proof= query, no mock route).
//     The browser build (no Tauri globals) renders SAMPLE_ITEMS with mode="sample".
//   - Queue normal + after checking two distinct .row-check inputs +
//     keyboard-focused checkbox and row action.
//   - 5 viewport widths: 1280, 768, 414, 375, 320 (unique names per capture).
//
// Environment:
//   PREVIEW_URL        Base preview URL. Loopback only
//                      (http://127.0.0.1[:port] or http://localhost[:port]).
//                      Default: http://127.0.0.1:1420. Path is always "/".
//   PROOF_VIEWPORTS_JSON Optional JSON array of viewports:
//                      [{ "label": "desktop-1280x800", "width": 1280, "height": 800 }]
//                      Default covers 1280x800, 768x800, 414x851, 375x812, 320x812.
//   PROOF_OUT_DIR      Output directory. Default: visual-proof-out
//   PROOF_TIMEOUT_MS   waitForSelector timeout per step. Default: 10000
//
// Output (only these two kinds):
//   queue-normal-<label>.png / .json
//   queue-selected-<label>.png / .json          (2 distinct .row-check checked)
//   queue-focus-check-<label>.png / .json       (keyboard-focused .row-check)
//   queue-focus-action-<label>.png / .json      (keyboard-focused .btn-row)
// JSON is the accessibility/geometry report: viewport, url, selector,
// boundingBox, probed regions, overlap checks, widths, focus outline,
// selected counts, console errors, page title, timestamp.
//
// Safety: safe synthetic fixture mode only — the browser (non-Tauri) build
// renders SAMPLE DATA with no daemon connection, no token, no persistence.
// This harness never supplies credentials, never touches a production daemon,
// refuses non-loopback preview URLs, performs no network fetch except the
// loopback Vite server, and keeps all failure diagnostics bounded.

import { chromium } from "playwright";
import fs from "node:fs";
import path from "node:path";

const DEFAULT_PREVIEW_URL = "http://127.0.0.1:1420";

// 5 widths required by the task: 1280 + 768/414/375/320.
const DEFAULT_VIEWPORTS = [
  { label: "desktop-1280x800", width: 1280, height: 800 },
  { label: "narrow-768x800", width: 768, height: 800 },
  { label: "mobile-414x851", width: 414, height: 851 },
  { label: "mobile-375x812", width: 375, height: 812 },
  { label: "mobile-320x812", width: 320, height: 812 },
];

const PROBE_SELECTORS = {
  toolbar: "section.toolbar",
  rows: "ul.rows",
  selectBar: "section.select-bar",
  detail: "section.detail-pane",
  statusbar: "footer.statusbar",
  search: "#queue-search",
  selectCount: ".select-count",
  selectAll: "#queue-select-all",
};

function fail(message) {
  console.error(`integrated-queue-visual: ERROR: ${message}`);
  process.exit(1);
}

function parseJsonEnv(envName, fallback) {
  const raw = process.env[envName];
  if (raw === undefined || raw.trim() === "") return fallback;
  try {
    return JSON.parse(raw);
  } catch (error) {
    fail(`invalid JSON in ${envName}: ${error.message}`);
  }
}

function normalizePreviewUrl(raw) {
  let url;
  try {
    url = new URL(raw);
  } catch {
    fail(`invalid PREVIEW_URL ${JSON.stringify(raw)}`);
  }
  if (url.protocol !== "http:") {
    fail(`PREVIEW_URL must be plain http loopback, got ${JSON.stringify(raw)}`);
  }
  const host = url.hostname.toLowerCase();
  if (host !== "127.0.0.1" && host !== "localhost") {
    fail(
      `PREVIEW_URL must be loopback (http://127.0.0.1[:port] or http://localhost[:port]), got ${JSON.stringify(raw)}`,
    );
  }
  return url.toString().replace(/\/+$/, "");
}

function normalizeViewports(value) {
  if (!Array.isArray(value) || value.length === 0) {
    fail("viewports list must be a non-empty JSON array");
  }
  return value.map((entry, index) => {
    if (entry === null || typeof entry !== "object" || Array.isArray(entry)) {
      fail(`viewports[${index}] must be an object {label, width, height}`);
    }
    if (
      typeof entry.label !== "string" ||
      !/^[A-Za-z0-9][A-Za-z0-9_-]*$/.test(entry.label)
    ) {
      fail(`viewports[${index}].label must match [A-Za-z0-9_-]+`);
    }
    for (const key of ["width", "height"]) {
      if (!Number.isInteger(entry[key]) || entry[key] < 320 || entry[key] > 4096) {
        fail(`viewports[${index}].${key} must be an integer in [320, 4096]`);
      }
    }
    return { label: entry.label, width: entry.width, height: entry.height };
  });
}

const previewBase = normalizePreviewUrl(
  process.env.PREVIEW_URL || DEFAULT_PREVIEW_URL,
);
const viewports = normalizeViewports(
  parseJsonEnv("PROOF_VIEWPORTS_JSON", DEFAULT_VIEWPORTS),
);
const outDir = process.env.PROOF_OUT_DIR || "visual-proof-out";
const timeoutMs = Number(process.env.PROOF_TIMEOUT_MS || "10000");
if (!Number.isInteger(timeoutMs) || timeoutMs < 1000 || timeoutMs > 120000) {
  fail("PROOF_TIMEOUT_MS must be an integer in [1000, 120000]");
}

fs.mkdirSync(outDir, { recursive: true });

// Bounded failure diagnostics (CI synthetic fixture mode only, no
// credentials, no network — local page state only). Every string is
// truncated and whitespace-collapsed so logs stay small and cannot leak
// unbounded DOM content. Called only on failure; the original error is
// always rethrown so the run still exits 1 and no PNG is written.
function sanitizeText(value, maxLen) {
  if (typeof value !== "string") return "";
  return value.replace(/\s+/g, " ").trim().slice(0, maxLen);
}

async function dumpDiagnostics(page, url, label, reason, extra) {
  const MAX_ERR = 500;
  const MAX_BODY = 2000;
  const MAX_OVERLAY = 2000;
  try {
    if (reason && typeof reason === "object") reason.__iqvDiagnosed = true;
    const title = await page.title().catch(() => "");
    const currentUrl = page.url ? page.url() : url;
    console.error(`integrated-queue-visual: DIAG url=${url}`);
    console.error(`integrated-queue-visual: DIAG currentUrl=${currentUrl}`);
    console.error(`integrated-queue-visual: DIAG state=${label}`);
    console.error(`integrated-queue-visual: DIAG title=${JSON.stringify(sanitizeText(title, 200))}`);
    console.error(`integrated-queue-visual: DIAG reason=${sanitizeText(String(reason && reason.message ? reason.message : reason), MAX_ERR)}`);
    const pageErrors = Array.isArray(extra?.pageErrors) ? extra.pageErrors : [];
    console.error(`integrated-queue-visual: DIAG pageerrors=${pageErrors.length}`);
    for (const [i, e] of pageErrors.slice(0, 5).entries()) {
      console.error(`integrated-queue-visual: DIAG pageerror[${i}]=${JSON.stringify(sanitizeText(String(e), MAX_ERR))}`);
    }
    const consoleErrors = Array.isArray(extra?.consoleErrors) ? extra.consoleErrors : [];
    console.error(`integrated-queue-visual: DIAG consoleErrors=${consoleErrors.length}`);
    for (const [i, e] of consoleErrors.slice(0, 10).entries()) {
      console.error(`integrated-queue-visual: DIAG console.error[${i}]=${JSON.stringify(sanitizeText(String(e), MAX_ERR))}`);
    }
    const bodyText = await page
      .evaluate(() => (document.body ? document.body.innerText : ""))
      .catch(() => "");
    console.error(`integrated-queue-visual: DIAG bodyText=${JSON.stringify(sanitizeText(bodyText, MAX_BODY))}`);
    const overlayText = await page
      .evaluate(() => {
        const els = Array.from(document.querySelectorAll("vite-error-overlay, #vite-error-overlay, .vite-error-overlay"));
        const parts = [];
        for (const el of els) {
          try {
            if (el.shadowRoot) parts.push(el.shadowRoot.textContent || "");
            parts.push(el.textContent || "");
          } catch { /* ignore */ }
        }
        return parts.join("\n");
      })
      .catch(() => "");
    if (sanitizeText(overlayText, 10).length > 0) {
      console.error(`integrated-queue-visual: DIAG viteOverlay=${JSON.stringify(sanitizeText(overlayText, MAX_OVERLAY))}`);
    } else {
      console.error(`integrated-queue-visual: DIAG viteOverlay=(none)`);
    }
    const counts = await page
      .evaluate((selectors) => {
        const out = {};
        for (const [key, sel] of Object.entries(selectors)) {
          try {
            out[key] = document.querySelectorAll(sel).length;
          } catch {
            out[key] = -1;
          }
        }
        try {
          out["rowCheck"] = document.querySelectorAll("input.row-check").length;
          out["rowBtnRow"] = document.querySelectorAll("button.btn-row").length;
          out["rowMain"] = document.querySelectorAll("button.row-main").length;
        } catch { /* ignore */ }
        return out;
      }, PROBE_SELECTORS)
      .catch(() => null);
    console.error(`integrated-queue-visual: DIAG counts=${JSON.stringify(counts)}`);
  } catch (diagError) {
    console.error(`integrated-queue-visual: DIAG collection failed: ${sanitizeText(String(diagError && diagError.message ? diagError.message : diagError), 300)}`);
  }
}

async function probeGeometry(page, selector) {
  const handle = await page.$(selector);
  if (!handle) return null;
  try {
    return await handle.boundingBox();
  } finally {
    await handle.dispose();
  }
}

async function readWidths(page) {
  return await page
    .evaluate(() => {
      const doc = document.documentElement;
      return {
        viewportWidth: window.innerWidth,
        viewportHeight: window.innerHeight,
        documentClientWidth: doc ? doc.clientWidth : null,
        documentScrollWidth: doc ? doc.scrollWidth : null,
        bodyScrollWidth: document.body ? document.body.scrollWidth : null,
        documentScrollHeight: doc ? doc.scrollHeight : null,
        bodyScrollHeight: document.body ? document.body.scrollHeight : null,
      };
    })
    .catch(() => null);
}

// No row-button overlap via DOMRects: for every li.row, the checkbox,
// the .row-main button, and the .row-actions cluster (when present) must
// not intersect each other in page coordinates.
async function checkRowOverlap(page) {
  return await page.evaluate(() => {
    const rows = Array.from(document.querySelectorAll("li.row"));
    const details = [];
    let overlapFound = false;
    const intersects = (a, b) => {
      if (!a || !b) return false;
      return !(
        a.right <= b.left ||
        b.right <= a.left ||
        a.bottom <= b.top ||
        b.bottom <= a.top
      );
    };
    for (const [index, row] of rows.entries()) {
      const check = row.querySelector("input.row-check");
      const main = row.querySelector("button.row-main");
      const actions = row.querySelector(".row-actions");
      const rc = check ? check.getBoundingClientRect() : null;
      const rm = main ? main.getBoundingClientRect() : null;
      const ra = actions ? actions.getBoundingClientRect() : null;
      const r = (x) =>
        x ? { x: x.x, y: x.y, width: x.width, height: x.height, left: x.left, right: x.right, top: x.top, bottom: x.bottom } : null;
      const cMain = intersects(rc, rm);
      const cActions = intersects(rm, ra);
      // Checkbox vs actions cluster should also never overlap.
      const cCheckActions = intersects(rc, ra);
      const bad = cMain || cActions || cCheckActions;
      if (bad) overlapFound = true;
      details.push({
        index,
        id: row.querySelector("input.row-check")?.id ?? null,
        checkMain: cMain,
        mainActions: cActions,
        checkActions: cCheckActions,
        rects: { check: r(rc), main: r(rm), actions: r(ra) },
      });
    }
    return { rowCount: rows.length, overlapFound, details };
  });
}

async function readSelectionState(page) {
  return await page.evaluate(() => {
    const checks = Array.from(document.querySelectorAll("input.row-check"));
    const checkedIds = checks.filter((c) => c.checked).map((c) => c.id);
    const countEl = document.querySelector(".select-count");
    const selectAll = document.querySelector("#queue-select-all");
    const bulkBtns = Array.from(document.querySelectorAll(".select-actions .btn-select"));
    const detailName = document.querySelector(".detail-name")?.textContent ?? null;
    const rowActionCount = document.querySelectorAll("button.btn-row").length;
    return {
      checkTotal: checks.length,
      checkedIds,
      checkedCount: checkedIds.length,
      selectCountText: countEl ? countEl.textContent : null,
      selectAllChecked: selectAll ? !!selectAll.checked : null,
      selectAllIndeterminate: selectAll ? !!selectAll.indeterminate : null,
      selectAllDisabled: selectAll ? !!selectAll.disabled : null,
      bulkButtons: bulkBtns.map((b) => ({
        label: (b.textContent || "").trim(),
        ariaLabel: b.getAttribute("aria-label"),
        disabled: !!b.disabled,
      })),
      detailName,
      rowActionCount,
    };
  });
}

async function readFocusState(page, selector) {
  return await page.evaluate((sel) => {
    const el = document.querySelector(sel);
    if (!el) return { found: false };
    const active = document.activeElement === el;
    const cs = window.getComputedStyle(el);
    const rect = el.getBoundingClientRect();
    const vw = window.innerWidth;
    const vh = window.innerHeight;
    // Not clipped: rect has size and intersects the visual viewport.
    const intersectsViewport = rect.width > 0 && rect.height > 0 &&
      rect.right > 0 && rect.bottom > 0 && rect.left < vw && rect.top < vh;
    return {
      found: true,
      active,
      tag: el.tagName,
      id: el.id || null,
      className: typeof el.className === "string" ? el.className : null,
      ariaLabel: el.getAttribute ? el.getAttribute("aria-label") : null,
      outlineStyle: cs.outlineStyle,
      outlineWidth: cs.outlineWidth,
      outlineColor: cs.outlineColor,
      outlineOffset: cs.outlineOffset,
      boxShadow: cs.boxShadow ? String(cs.boxShadow).slice(0, 200) : "",
      rect: { x: rect.x, y: rect.y, width: rect.width, height: rect.height, left: rect.left, right: rect.right, top: rect.top, bottom: rect.bottom },
      viewport: { width: vw, height: vh },
      intersectsViewport,
      outlineVisible: cs.outlineStyle !== "none" && cs.outlineWidth !== "0px",
    };
  }, selector);
}

async function captureState(browser, viewport, stateName, url, page, pageErrors, consoleErrors, extraReport) {
  const failNow = async (message) => {
    const reason = new Error(message);
    await dumpDiagnostics(page, url, `${stateName}-${viewport.label}`, reason, { pageErrors, consoleErrors });
    throw reason;
  };
  if (pageErrors.length > 0) {
    await failNow(`pageerror before capture ${stateName} at ${url}: ${String(pageErrors[0]).slice(0, 500)}`);
  }
  const primary = await probeGeometry(page, "ul.rows");
  if (primary === null) {
    await failNow(`required selector "ul.rows" has no geometry at ${url}`);
  }
  const widths = await readWidths(page);
  const probes = {};
  for (const [key, selector] of Object.entries(PROBE_SELECTORS)) {
    probes[key] = { selector, boundingBox: await probeGeometry(page, selector) };
  }
  const overlap = await checkRowOverlap(page);
  const selection = await readSelectionState(page);
  let accessibility = null;
  try {
    accessibility = await page.accessibility.snapshot();
  } catch { accessibility = null; }
  if (pageErrors.length > 0) {
    await failNow(`pageerror at ${url} (${stateName}): ${String(pageErrors[0]).slice(0, 500)}`);
  }
  const pngName = `${stateName}-${viewport.label}.png`;
  const jsonName = `${stateName}-${viewport.label}.json`;
  await page.screenshot({ path: path.join(outDir, pngName), fullPage: true });
  const report = {
    tool: "integrated-queue-visual",
    name: stateName,
    label: viewport.label,
    viewport: { width: viewport.width, height: viewport.height },
    fullPage: true,
    // Production App default browser sample: no ?proof= query, no mock route.
    url,
    selector: "ul.rows",
    boundingBox: primary,
    probes,
    widths,
    responsive: widths
      ? {
          documentScrollWidth: widths.documentScrollWidth,
          viewportWidth: widths.viewportWidth,
          noHorizontalOverflow:
            widths.documentScrollWidth !== null && widths.viewportWidth !== null
              ? widths.documentScrollWidth <= widths.viewportWidth + 1
              : null,
        }
      : null,
    overlap,
    selection,
    focus: extraReport?.focus ?? null,
    keyboard: extraReport?.keyboard ?? null,
    detailBefore: extraReport?.detailBefore ?? null,
    detailAfter: extraReport?.detailAfter ?? null,
    detailUnchanged: extraReport?.detailUnchanged ?? null,
    consoleErrors,
    pageTitle: await page.title().catch(() => ""),
    accessibilitySnapshot: accessibility,
    capturedAt: new Date().toISOString(),
  };
  fs.writeFileSync(path.join(outDir, jsonName), `${JSON.stringify(report, null, 2)}\n`);
  console.log(
    `integrated-queue-visual: captured ${pngName} + ${jsonName} ` +
      `viewport=${viewport.width}x${viewport.height} url=${url} ` +
      `state=${stateName} docScrollW=${widths ? widths.documentScrollWidth : "n/a"} ` +
      `winW=${widths ? widths.viewportWidth : "n/a"} checked=${selection.checkedCount} ` +
      `indeterminate=${selection.selectAllIndeterminate} overlap=${overlap.overlapFound} ` +
      `focus=${extraReport?.focus ? `${extraReport.focus.selector} active=${extraReport.focus.active} outline=${extraReport.focus.outlineStyle}/${extraReport.focus.outlineWidth}` : "(none)"}`,
  );
  return report;
}

async function runViewport(browser, viewport) {
  const url = `${previewBase}/`;
  const context = await browser.newContext({
    viewport: { width: viewport.width, height: viewport.height },
  });
  const page = await context.newPage();
  const pageErrors = [];
  page.on("pageerror", (error) => {
    pageErrors.push(error && error.stack ? error.stack : String(error));
  });
  const consoleErrors = [];
  page.on("console", (message) => {
    if (message.type() === "error") {
      const text = message.text();
      consoleErrors.push(text);
      console.error(`integrated-queue-visual: console.error at ${url} [${viewport.label}]: ${text.slice(0, 500)}`);
    }
  });
  const failNow = async (message) => {
    const reason = new Error(message);
    await dumpDiagnostics(page, url, viewport.label, reason, { pageErrors, consoleErrors });
    throw reason;
  };
  try {
    await page.goto(url, { waitUntil: "domcontentloaded", timeout: timeoutMs });
    // Hard requirements: actual integrated sample UI must be present.
    for (const sel of ["ul.rows", "section.select-bar", "section.detail-pane", "input.row-check", ".select-count", "#queue-select-all"]) {
      await page
        .waitForSelector(sel, { timeout: timeoutMs, state: "visible" })
        .catch(async (waitError) => {
          const reason = new Error(
            `required selector ${JSON.stringify(sel)} not visible at ${url} [${viewport.label}] within ${timeoutMs}ms`,
          );
          if (waitError && waitError.message) reason.cause = waitError.message;
          await dumpDiagnostics(page, url, viewport.label, reason, { pageErrors, consoleErrors });
          throw reason;
        });
    }
    if (pageErrors.length > 0) {
      await failNow(`pageerror before capture at ${url} [${viewport.label}]: ${String(pageErrors[0]).slice(0, 500)}`);
    }
    await page.$eval("ul.rows", (el) => {
      if (el && typeof el.scrollIntoView === "function") el.scrollIntoView({ block: "nearest", inline: "nearest" });
    }).catch(() => {});

    const rowCheckCount = await page.locator("input.row-check").count();
    if (rowCheckCount < 2) {
      await failNow(`need at least 2 distinct input.row-check controls at ${url} [${viewport.label}], found ${rowCheckCount}`);
    }

    // Detail baseline: checkbox selection must never change detail inspection.
    const detailBefore = await page.evaluate(() => document.querySelector(".detail-name")?.textContent ?? null);

    // ---- State 1: normal (no selection) ----
    {
      const sel = await readSelectionState(page);
      if (sel.checkedCount !== 0) {
        await failNow(`normal state must start with 0 checked at ${url} [${viewport.label}], got ${sel.checkedCount} (${JSON.stringify(sel.checkedIds).slice(0, 300)})`);
      }
      const widths = await readWidths(page);
      if (widths && widths.documentScrollWidth !== null && widths.viewportWidth !== null && widths.documentScrollWidth > widths.viewportWidth + 1) {
        await failNow(`horizontal overflow in normal state at ${url} [${viewport.label}]: docScrollW=${widths.documentScrollWidth} winW=${widths.viewportWidth}`);
      }
      const overlap = await checkRowOverlap(page);
      if (overlap.overlapFound) {
        await failNow(`row-button overlap in normal state at ${url} [${viewport.label}]: ${JSON.stringify(overlap.details.filter((d) => d.checkMain || d.mainActions || d.checkActions)).slice(0, 1000)}`);
      }
      if (sel.rowActionCount < 1) {
        await failNow(`existing individual row action missing in normal state at ${url} [${viewport.label}] (expected >=1 button.btn-row in sample mode)`);
      }
      const bulkLabels = sel.bulkButtons.map((b) => b.label);
      for (const want of ["Pause", "Stop", "Remove"]) {
        if (!bulkLabels.includes(want)) {
          await failNow(`selected bulk action ${JSON.stringify(want)} missing in normal state at ${url} [${viewport.label}]: got ${JSON.stringify(bulkLabels)}`);
        }
      }
      if (!sel.bulkButtons.every((b) => b.disabled === true)) {
        await failNow(`selected Pause/Stop/Remove must be disabled in normal state at ${url} [${viewport.label}]: ${JSON.stringify(sel.bulkButtons).slice(0, 500)}`);
      }
      await captureState(browser, viewport, "queue-normal", url, page, pageErrors, consoleErrors, {
        detailBefore,
        detailAfter: sel.detailName,
        detailUnchanged: sel.detailName === detailBefore,
      });
    }

    // ---- State 2: after checking two distinct .row-check inputs (real clicks) ----
    const firstTwoIds = await page.evaluate(() => Array.from(document.querySelectorAll("input.row-check")).slice(0, 2).map((c) => `#${c.id}`));
    if (firstTwoIds.length < 2) {
      await failNow(`need two distinct .row-check ids at ${url} [${viewport.label}], got ${JSON.stringify(firstTwoIds)}`);
    }
    // Real control interaction: mouse click each checkbox.
    await page.locator(firstTwoIds[0]).click({ timeout: timeoutMs });
    await page.locator(firstTwoIds[1]).click({ timeout: timeoutMs });
    // Let Svelte settle the count + indeterminate.
    await page.waitForFunction(() => (document.querySelector(".select-count")?.textContent || "").includes("2 selected"), null, { timeout: timeoutMs })
      .catch(async () => {
        await failNow(`selected count did not reach "2 selected" after checking two .row-check inputs at ${url} [${viewport.label}]`);
      });
    {
      const sel = await readSelectionState(page);
      if (sel.checkedCount !== 2) {
        await failNow(`expected 2 checked after two row-check clicks at ${url} [${viewport.label}], got ${sel.checkedCount} (${JSON.stringify(sel.checkedIds).slice(0, 300)}) text=${JSON.stringify(sel.selectCountText)}`);
      }
      if (!String(sel.selectCountText || "").includes("2 selected")) {
        await failNow(`select-count must read "2 selected" at ${url} [${viewport.label}], got ${JSON.stringify(sel.selectCountText)}`);
      }
      if (sel.selectAllIndeterminate !== true) {
        await failNow(`select-all must be indeterminate with 2 of ${sel.checkTotal} checked at ${url} [${viewport.label}] (checked=${sel.selectAllChecked} indeterminate=${sel.selectAllIndeterminate})`);
      }
      if (sel.detailName !== detailBefore) {
        await failNow(`detail must be unchanged by checkbox at ${url} [${viewport.label}]: before=${JSON.stringify(detailBefore)} after=${JSON.stringify(sel.detailName)}`);
      }
      if (sel.rowActionCount < 1) {
        await failNow(`existing individual action must remain after selection at ${url} [${viewport.label}] (button.btn-row count=${sel.rowActionCount})`);
      }
      const bulkLabels = sel.bulkButtons.map((b) => b.label);
      for (const want of ["Pause", "Stop", "Remove"]) {
        if (!bulkLabels.includes(want)) {
          await failNow(`selected bulk action ${JSON.stringify(want)} missing after selection at ${url} [${viewport.label}]: got ${JSON.stringify(bulkLabels)}`);
        }
      }
      if (!sel.bulkButtons.every((b) => b.disabled === true)) {
        await failNow(`selected Pause/Stop/Remove must stay disabled after selection at ${url} [${viewport.label}]: ${JSON.stringify(sel.bulkButtons).slice(0, 500)}`);
      }
      const widths = await readWidths(page);
      if (widths && widths.documentScrollWidth !== null && widths.viewportWidth !== null && widths.documentScrollWidth > widths.viewportWidth + 1) {
        await failNow(`horizontal overflow after selection at ${url} [${viewport.label}]: docScrollW=${widths.documentScrollWidth} winW=${widths.viewportWidth}`);
      }
      const overlap = await checkRowOverlap(page);
      if (overlap.overlapFound) {
        await failNow(`row-button overlap after selection at ${url} [${viewport.label}]: ${JSON.stringify(overlap.details.filter((d) => d.checkMain || d.mainActions || d.checkActions)).slice(0, 1000)}`);
      }
      await captureState(browser, viewport, "queue-selected", url, page, pageErrors, consoleErrors, {
        detailBefore,
        detailAfter: sel.detailName,
        detailUnchanged: sel.detailName === detailBefore,
        keyboard: { clicked: firstTwoIds },
      });
    }

    // ---- State 3: keyboard-focused checkbox (native Tab/Space) ----
    // Pick the third row-check (stays unchecked) for a pure focus capture,
    // but first prove native Space toggles it on and off reliably.
    const thirdSelector = await page.evaluate(() => {
      const all = Array.from(document.querySelectorAll("input.row-check"));
      if (all.length < 3) return null;
      return `#${all[2].id}`;
    });
    if (!thirdSelector) {
      await failNow(`need a third input.row-check for keyboard focus at ${url} [${viewport.label}]`);
    }
    // Native focus + Space on: 2 -> 3 selected.
    await page.locator(thirdSelector).focus({ timeout: timeoutMs });
    await page.keyboard.press("Space");
    await page.waitForFunction(() => (document.querySelector(".select-count")?.textContent || "").includes("3 selected"), null, { timeout: timeoutMs })
      .catch(async () => {
        await failNow(`Space on focused checkbox did not reach "3 selected" at ${url} [${viewport.label}]`);
      });
    // Space off again: 3 -> 2 selected (restores the two-checked baseline).
    await page.keyboard.press("Space");
    await page.waitForFunction(() => (document.querySelector(".select-count")?.textContent || "").includes("2 selected"), null, { timeout: timeoutMs })
      .catch(async () => {
        await failNow(`second Space on focused checkbox did not restore "2 selected" at ${url} [${viewport.label}]`);
      });
    // Tab moves focus natively; record where it lands (must leave the checkbox).
    const focusBeforeTab = await page.evaluate(() => document.activeElement ? `${document.activeElement.tagName}#${document.activeElement.id || "(no-id)"}.${(document.activeElement.className && typeof document.activeElement.className === "string" ? document.activeElement.className : "").split(" ")[0] || "(no-class)"}` : "(none)");
    await page.keyboard.press("Tab");
    const focusAfterTab = await page.evaluate(() => document.activeElement ? `${document.activeElement.tagName}#${document.activeElement.id || "(no-id)"}.${(document.activeElement.className && typeof document.activeElement.className === "string" ? document.activeElement.className : "").split(" ")[0] || "(no-class)"}` : "(none)");
    // Re-focus the third checkbox natively for the focus capture.
    await page.locator(thirdSelector).focus({ timeout: timeoutMs });
    await page.locator(thirdSelector).scrollIntoViewIfNeeded({ timeout: timeoutMs }).catch(() => {});
    {
      const sel = await readSelectionState(page);
      if (sel.checkedCount !== 2) {
        await failNow(`keyboard round-trip must restore 2 checked at ${url} [${viewport.label}], got ${sel.checkedCount}`);
      }
      if (sel.detailName !== detailBefore) {
        await failNow(`detail must stay unchanged through keyboard checkbox use at ${url} [${viewport.label}]: before=${JSON.stringify(detailBefore)} after=${JSON.stringify(sel.detailName)}`);
      }
      const focus = { selector: thirdSelector, ...(await readFocusState(page, thirdSelector)) };
      if (!focus.found) {
        await failNow(`focused checkbox ${thirdSelector} not found at ${url} [${viewport.label}]`);
      }
      if (!focus.active) {
        await failNow(`checkbox ${thirdSelector} is not the activeElement at ${url} [${viewport.label}]`);
      }
      if (!focus.outlineVisible) {
        await failNow(`focused checkbox outline not visible at ${url} [${viewport.label}]: style=${focus.outlineStyle} width=${focus.outlineWidth}`);
      }
      if (!focus.intersectsViewport) {
        await failNow(`focused checkbox clipped outside viewport at ${url} [${viewport.label}]: rect=${JSON.stringify(focus.rect)} viewport=${JSON.stringify(focus.viewport)}`);
      }
      const widths = await readWidths(page);
      if (widths && widths.documentScrollWidth !== null && widths.viewportWidth !== null && widths.documentScrollWidth > widths.viewportWidth + 1) {
        await failNow(`horizontal overflow on focus-check at ${url} [${viewport.label}]: docScrollW=${widths.documentScrollWidth} winW=${widths.viewportWidth}`);
      }
      const overlap = await checkRowOverlap(page);
      if (overlap.overlapFound) {
        await failNow(`row-button overlap on focus-check at ${url} [${viewport.label}]`);
      }
      await captureState(browser, viewport, "queue-focus-check", url, page, pageErrors, consoleErrors, {
        detailBefore,
        detailAfter: sel.detailName,
        detailUnchanged: sel.detailName === detailBefore,
        focus,
        keyboard: { clicked: firstTwoIds, spaceRoundTrip: "2->3->2", tab: { before: focusBeforeTab, after: focusAfterTab } },
      });
    }

    // ---- State 4: keyboard-focused row action (first .btn-row) ----
    const actionSelector = await page.evaluate(() => {
      const btn = document.querySelector("button.btn-row");
      if (!btn) return null;
      if (btn.id) return `#${btn.id}`;
      const label = btn.getAttribute("aria-label");
      if (label) return `button.btn-row[aria-label=${JSON.stringify(label)}]`;
      return "button.btn-row";
    });
    if (!actionSelector) {
      await failNow(`no individual row action (button.btn-row) to focus at ${url} [${viewport.label}]`);
    }
    await page.locator(actionSelector).first().focus({ timeout: timeoutMs });
    await page.locator(actionSelector).first().scrollIntoViewIfNeeded({ timeout: timeoutMs }).catch(() => {});
    {
      const sel = await readSelectionState(page);
      const focusSelector = actionSelector.startsWith("button.btn-row[") ? "button.btn-row" : actionSelector;
      const focus = { selector: focusSelector, ...(await readFocusState(page, focusSelector)) };
      if (!focus.found) {
        await failNow(`focused row action ${focusSelector} not found at ${url} [${viewport.label}]`);
      }
      if (!focus.active) {
        await failNow(`row action ${focusSelector} is not the activeElement at ${url} [${viewport.label}]`);
      }
      if (!focus.outlineVisible) {
        await failNow(`focused row-action outline not visible at ${url} [${viewport.label}]: style=${focus.outlineStyle} width=${focus.outlineWidth}`);
      }
      if (!focus.intersectsViewport) {
        await failNow(`focused row action clipped outside viewport at ${url} [${viewport.label}]: rect=${JSON.stringify(focus.rect)} viewport=${JSON.stringify(focus.viewport)}`);
      }
      if (sel.rowActionCount < 1) {
        await failNow(`existing individual action missing on focus-action at ${url} [${viewport.label}]`);
      }
      const widths = await readWidths(page);
      if (widths && widths.documentScrollWidth !== null && widths.viewportWidth !== null && widths.documentScrollWidth > widths.viewportWidth + 1) {
        await failNow(`horizontal overflow on focus-action at ${url} [${viewport.label}]: docScrollW=${widths.documentScrollWidth} winW=${widths.viewportWidth}`);
      }
      const overlap = await checkRowOverlap(page);
      if (overlap.overlapFound) {
        await failNow(`row-button overlap on focus-action at ${url} [${viewport.label}]`);
      }
      await captureState(browser, viewport, "queue-focus-action", url, page, pageErrors, consoleErrors, {
        detailBefore,
        detailAfter: sel.detailName,
        detailUnchanged: sel.detailName === detailBefore,
        focus,
        keyboard: { focusOnly: true },
      });
    }
  } catch (error) {
    if (!error || error.__iqvDiagnosed !== true) {
      await dumpDiagnostics(page, url, viewport.label, error, { pageErrors, consoleErrors });
    }
    throw error;
  } finally {
    await context.close();
  }
}

const browser = await chromium.launch();
try {
  for (const viewport of viewports) {
    // eslint-disable-next-line no-await-in-loop
    await runViewport(browser, viewport);
  }
} finally {
  await browser.close();
}

console.log(
  `integrated-queue-visual: done viewports=${viewports.length} states=4 outDir=${outDir}`,
);
