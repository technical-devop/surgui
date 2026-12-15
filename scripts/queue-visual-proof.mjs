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
//                      [{ "name": "queue", "path": "/", "waitFor": "ul.rows" }]
//                      Each target requires `name` and `waitFor` (CSS selector).
//                      `path` is appended to PREVIEW_URL (default "/").
//                      Empty/unset uses safe synthetic-fixture defaults below.
//   PROOF_VIEWPORTS_JSON Optional JSON array of viewports:
//                      [{ "label": "desktop-1280x800", "width": 1280, "height": 800 }]
//                      Default covers 1280x800, 900x650, and 375x812.
//   PROOF_OUT_DIR      Output directory. Default: visual-proof-out
//   PROOF_TIMEOUT_MS   waitForSelector timeout per target. Default: 10000
//
// Output (only these two kinds):
//   <name>-<viewport-label>.png   Actual browser pixels (viewport screenshot).
//   <name>-<viewport-label>.json  Accessibility/geometry report:
//                                  viewport, url, selector, boundingBox,
//                                  probed regions, page title, timestamp.
//
// Safety: safe synthetic fixture mode only — the browser (non-Tauri) build
// renders SAMPLE DATA with no daemon connection, no token, no persistence.
// This harness never supplies credentials, never touches a production daemon,
// and refuses non-loopback preview URLs.

import { chromium } from "playwright";
import fs from "node:fs";
import path from "node:path";

const DEFAULT_PREVIEW_URL = "http://127.0.0.1:1420";

// Safe fixture defaults: selectors observed in src/lib/QueueScreen.svelte
// (browser sample mode). The separate worker's queue/dialog/settings screens
// override these via PROOF_TARGETS_JSON — never by editing this file per run.
const DEFAULT_TARGETS = [
  { name: "queue", path: "/", waitFor: "ul.rows" },
  { name: "queue-detail", path: "/", waitFor: "section.detail-pane" },
];

const DEFAULT_VIEWPORTS = [
  { label: "desktop-1280x800", width: 1280, height: 800 },
  { label: "narrow-900x650", width: 900, height: 650 },
  { label: "mobile-375x812", width: 375, height: 812 },
];

// Optional probes for the geometry report. Absent regions record null —
// only the required `waitFor` selector is fatal when missing.
const PROBE_SELECTORS = {
  toolbar: "section.toolbar",
  rows: "ul.rows",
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
  try {
    await page.goto(url, { waitUntil: "domcontentloaded", timeout: timeoutMs });
    // Hard requirement: the actual app UI state must be present.
    // Missing selector => throw => fail the run, never synthesize pixels.
    await page
      .waitForSelector(target.waitFor, { timeout: timeoutMs, state: "visible" })
      .catch(() => {
        throw new Error(
          `required selector ${JSON.stringify(target.waitFor)} not visible at ${url} within ${timeoutMs}ms`,
        );
      });
    const primary = await probeGeometry(page, target.waitFor);
    if (primary === null) {
      throw new Error(
        `required selector ${JSON.stringify(target.waitFor)} has no geometry at ${url}`,
      );
    }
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
    const pngName = `${target.name}-${viewport.label}.png`;
    const jsonName = `${target.name}-${viewport.label}.json`;
    // Actual browser pixels only — no synthetic or placeholder images.
    await page.screenshot({ path: path.join(outDir, pngName), fullPage: false });
    const report = {
      tool: "queue-visual-proof",
      name: target.name,
      label: viewport.label,
      viewport: { width: viewport.width, height: viewport.height },
      url,
      selector: target.waitFor,
      boundingBox: primary,
      probes,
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
        `selector=${target.waitFor}`,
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
