// queue-visual-proof.mjs
//
// CI-only visual-proof capture harness. No app UI edits. No synthetic images:
// every PNG is actual Chromium pixels via Playwright. Fails (exit 1, no PNG)
// when any required selector/state is missing instead of faking a screenshot.
//
// Environment:
//   PREVIEW_URL        Base preview URL. Loopback only
//                      (http://127.0.0.1[:port][/...] or http://localhost...).
//                      Default: http://127.0.0.1:1420
//   PROOF_TARGETS_JSON Optional JSON array of targets:
//                      [{ "name": "queue", "path": "/?proof=queue", "waitFor": "ul.rows" }]
//                      Each target requires `name` and `waitFor` (CSS selector).
//                      `path` is appended to PREVIEW_URL (default "/?proof=...").
//                      Empty/unset uses proof-state defaults below
//                      (queue, queue-selected, delete-dialog, settings).
//   PROOF_VIEWPORTS_JSON Optional JSON array of viewports:
//                      [{ "label": "desktop-1280x800", "width": 1280, "height": 800 }]
//                      Default covers 1280x800, 900x650, 375x812, and 320x812.
//   PROOF_OUT_DIR      Output directory. Default: visual-proof-out
//   PROOF_TIMEOUT_MS   waitForSelector timeout per target. Default: 10000
//
// Output (only these two kinds):
//   <name>-<viewport-label>.png   Actual browser pixels (full-page screenshot,
//                                  so tall content such as the settings area is
//                                  never clipped; viewport size is retained in
//                                  the paired JSON report).
//   <name>-<viewport-label>.json  Accessibility/geometry report:
//                                  viewport, url, selector, boundingBox,
//                                  probed regions, document/content widths,
//                                  console errors, page title, timestamp.
//
// Safety: safe synthetic fixture mode only — the browser (non-Tauri) build
// renders SAMPLE DATA with no daemon connection, no token, no persistence.
// This harness never supplies credentials, never touches a production daemon,
// and refuses non-loopback preview URLs.

import { chromium } from "playwright";
import fs from "node:fs";
import path from "node:path";

const DEFAULT_PREVIEW_URL = "http://127.0.0.1:1420";

// Proof-state defaults: deep-linkable ?proof= states from src/lib/App.svelte
// (browser sample mode). Overridable per run via PROOF_TARGETS_JSON.
const DEFAULT_TARGETS = [
  { name: "queue", path: "/?proof=queue", waitFor: "ul.rows" },
  {
    name: "queue-selected",
    path: "/?proof=queue-selected",
    waitFor: "section.select-bar",
  },
  {
    name: "delete-dialog",
    path: "/?proof=delete-dialog",
    waitFor: '[role="dialog"]',
  },
  {
    name: "settings",
    path: "/?proof=settings",
    waitFor: "section.backup-panel",
  },
];

const DEFAULT_VIEWPORTS = [
  { label: "desktop-1280x800", width: 1280, height: 800 },
  { label: "narrow-900x650", width: 900, height: 650 },
  { label: "mobile-375x812", width: 375, height: 812 },
  { label: "mobile-320x812", width: 320, height: 812 },
];

// Optional probes for the geometry report. Absent regions record null —
// only the required `waitFor` selector is fatal when missing.
const PROBE_SELECTORS = {
  toolbar: "section.toolbar",
  rows: "ul.rows",
  selectBar: "section.select-bar",
  dialog: '[role="dialog"]',
  backupPanel: "section.backup-panel",
  detail: "section.detail-pane",
  statusbar: "footer.statusbar",
  search: "#queue-search",
};

function fail(message) {
  console.error(`visual-proof: ERROR: ${message}`);
  process.exit(1);
}

function sanitizeName(name) {
  if (typeof name !== "string" || !/^[A-Za-z0-9][A-Za-z0-9_-]*$/.test(name)) {
    fail(
      `invalid target name ${JSON.stringify(name)} (use [A-Za-z0-9_-], leading alphanumeric)`,
    );
  }
  return name;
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

function normalizeTargets(value) {
  if (!Array.isArray(value) || value.length === 0) {
    fail("targets list must be a non-empty JSON array");
  }
  return value.map((entry, index) => {
    if (entry === null || typeof entry !== "object" || Array.isArray(entry)) {
      fail(`targets[${index}] must be an object {name, path?, waitFor}`);
    }
    const name = sanitizeName(entry.name);
    const targetPath =
      entry.path === undefined || entry.path === null ? "/" : entry.path;
    if (typeof targetPath !== "string" || !targetPath.startsWith("/")) {
      fail(`targets[${index}].path must be a string starting with "/"`);
    }
    if (typeof entry.waitFor !== "string" || entry.waitFor.trim() === "") {
      fail(`targets[${index}].waitFor must be a non-empty CSS selector string`);
    }
    return { name, path: targetPath, waitFor: entry.waitFor };
  });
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
const targets = normalizeTargets(
  parseJsonEnv("PROOF_TARGETS_JSON", DEFAULT_TARGETS),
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

async function probeGeometry(page, selector) {
  const handle = await page.$(selector);
  if (!handle) return null;
  try {
    const box = await handle.boundingBox();
    return box;
  } finally {
    await handle.dispose();
  }
}

async function captureOne(browser, viewport, target) {
  const url = `${previewBase}${target.path}`;
  const context = await browser.newContext({
    viewport: { width: viewport.width, height: viewport.height },
  });
  const page = await context.newPage();
  // Fail loudly on app runtime errors — never swallow them silently.
  let pageError = null;
  page.on("pageerror", (error) => {
    pageError = error;
  });
  const consoleErrors = [];
  page.on("console", (message) => {
    if (message.type() === "error") {
      const text = message.text();
      consoleErrors.push(text);
      console.error(`visual-proof: console.error at ${url}: ${text}`);
    }
  });
  try {
    await page.goto(url, { waitUntil: "domcontentloaded", timeout: timeoutMs });
    // Hard requirement: the actual app UI state must be present and visible.
    // Missing selector => throw => fail the run, never synthesize pixels.
    await page
      .waitForSelector(target.waitFor, { timeout: timeoutMs, state: "visible" })
      .catch(() => {
        throw new Error(
          `required selector ${JSON.stringify(target.waitFor)} not visible at ${url} within ${timeoutMs}ms`,
        );
      });
    if (pageError) {
      throw new Error(
        `pageerror before capture at ${url}: ${pageError.message ?? pageError}`,
      );
    }
    // Ensure the target (e.g. the full settings area) is scrolled into view
    // so it is not clipped in viewport-gated layouts.
    await page.$eval(target.waitFor, (el) => {
      if (el && typeof el.scrollIntoView === "function") {
        el.scrollIntoView({ block: "nearest", inline: "nearest" });
      }
    }).catch(() => {});
    const primary = await probeGeometry(page, target.waitFor);
    if (primary === null) {
      throw new Error(
        `required selector ${JSON.stringify(target.waitFor)} has no geometry at ${url}`,
      );
    }
    // Responsive geometry: measure, never mask. Overflow is reported, not
    // hidden (no CSS overrides here) so the JSON shows the true widths.
    const widths = await page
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
    const probes = {};
    for (const [key, selector] of Object.entries(PROBE_SELECTORS)) {
      probes[key] = { selector, boundingBox: await probeGeometry(page, selector) };
    }
    let accessibility = null;
    try {
      accessibility = await page.accessibility.snapshot();
    } catch {
      accessibility = null;
    }
    if (pageError) {
      throw new Error(
        `pageerror at ${url}: ${pageError.message ?? pageError}`,
      );
    }
    const pngName = `${target.name}-${viewport.label}.png`;
    const jsonName = `${target.name}-${viewport.label}.json`;
    // Full-page pixels so all content (including the complete settings area)
    // is visible; the actual viewport size stays in the JSON metadata.
    await page.screenshot({ path: path.join(outDir, pngName), fullPage: true });
    const report = {
      tool: "queue-visual-proof",
      name: target.name,
      label: viewport.label,
      viewport: { width: viewport.width, height: viewport.height },
      fullPage: true,
      url,
      selector: target.waitFor,
      boundingBox: primary,
      probes,
      widths,
      responsive: widths
        ? {
            documentScrollWidth: widths.documentScrollWidth,
            viewportWidth: widths.viewportWidth,
            noHorizontalOverflow:
              widths.documentScrollWidth !== null &&
              widths.viewportWidth !== null
                ? widths.documentScrollWidth <= widths.viewportWidth
                : null,
          }
        : null,
      consoleErrors,
      pageTitle: await page.title().catch(() => ""),
      accessibilitySnapshot: accessibility,
      capturedAt: new Date().toISOString(),
    };
    fs.writeFileSync(
      path.join(outDir, jsonName),
      `${JSON.stringify(report, null, 2)}\n`,
    );
    console.log(
      `visual-proof: captured ${pngName} + ${jsonName} ` +
        `viewport=${viewport.width}x${viewport.height} url=${url} ` +
        `selector=${target.waitFor} ` +
        `docScrollW=${widths ? widths.documentScrollWidth : "n/a"} ` +
        `winW=${widths ? widths.viewportWidth : "n/a"}`,
    );
  } finally {
    await context.close();
  }
}

const browser = await chromium.launch();
try {
  for (const viewport of viewports) {
    for (const target of targets) {
      // eslint-disable-next-line no-await-in-loop
      await captureOne(browser, viewport, target);
    }
  }
} finally {
  await browser.close();
}

console.log(
  `visual-proof: done targets=${targets.length} viewports=${viewports.length} outDir=${outDir}`,
);
