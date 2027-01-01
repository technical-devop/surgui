// @ts-nocheck — exercised at runtime by node --test (type stripping).
// Focused privacy guards for CollisionDialog.svelte: the daemon-supplied
// filename must stay out of the DOM until the user explicitly reveals it
// for that exact prompt, and must never reach attributes, live regions,
// logging, or IPC.
import { describe, it } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const here = path.dirname(fileURLToPath(import.meta.url));
const dialog = fs.readFileSync(path.join(here, "..", "CollisionDialog.svelte"), "utf8");
const script = dialog.slice(dialog.indexOf("<script"), dialog.indexOf("</script>"));
const template = dialog.slice(dialog.indexOf('<div class="collision-layer"'));

describe("collision dialog filename privacy", () => {
  it("renders the filename in exactly one place, guarded by the reveal state", () => {
    const renders = template.split("{prompt.filename}").length - 1;
    assert.equal(renders, 1, "the template must render the filename exactly once");
    assert.match(
      template,
      /\{#if filenameRevealed\}[\s\S]*?<code class="collision-file">\{prompt\.filename\}<\/code>[\s\S]*?\{\/if\}/,
      "the sole filename render must sit inside {#if filenameRevealed}, so hiding removes it from the DOM",
    );
    // Svelte text interpolation is the escaped form; raw HTML injection of
    // the untrusted name would defeat both privacy and XSS safety.
    assert.doesNotMatch(dialog, /\{@html/);
  });

  it("keeps the filename out of attributes, titles, and labels by default", () => {
    assert.doesNotMatch(
      template,
      /(?:aria-label|aria-labelledby|aria-describedby|title|alt|value|href|src)\s*=\s*\{[^}]*prompt\.filename/,
      "no attribute may interpolate the filename, revealed or not",
    );
    assert.doesNotMatch(
      template,
      /(?:aria-label|title)\s*=[^>]*prompt\.filename/,
      "no attribute value may contain the filename expression anywhere on the tag",
    );
    // The described-by lead is generic copy: it must never carry the name,
    // or a screen reader would announce it before any reveal.
    const lead = template.match(/<p class="collision-lead" id="collision-desc">([\s\S]*?)<\/p>/)?.[1] ?? "";
    assert.match(lead, /An existing file has the same name\./);
    assert.ok(!lead.includes("prompt.filename"), "the lead must not reference the filename");
    // Live regions only ever carry the static status/error copy.
    for (const live of template.match(/role="(?:status|alert)"[^<]*>([^<]*)/g) ?? []) {
      assert.ok(!live.includes("prompt.filename"), `live region must stay generic: ${live}`);
    }
  });

  it("offers Reveal/Hide with the sensitive-information warning and generic numbered copy", () => {
    assert.match(template, /<button\s+type="button"\s+class="collision-reveal"/);
    assert.match(template, /aria-expanded=\{filenameRevealed\}/);
    assert.match(template, /onclick=\{toggleFilename\}/);
    assert.match(template, /filenameRevealed \? "Hide filename" : "Reveal filename"/);
    assert.match(template, /Filename may contain sensitive information\./);
    assert.match(
      template,
      /saves the new download under a numbered name\./,
      "the download-anyway copy keeps the generic numbered-name wording",
    );
    assert.doesNotMatch(dialog, /anywaysName/, "no derived numbered filename may be computed");
    assert.doesNotMatch(dialog, /\(1\)/, "no numbered-example derivation may remain");
    assert.doesNotMatch(template, /numbered name such as/, "no derived example may leak the name");
  });

  it("resets the reveal synchronously on a new identity or changed filename", () => {
    assert.match(
      script,
      /const collisionKey = \$derived\(\s*prompt \? `\$\{prompt\.handle\}\\0\$\{prompt\.filename\}` : null,\s*\);/,
      "identity is handle + filename, derived synchronously during render",
    );
    assert.match(
      script,
      /const filenameRevealed = \$derived\(\s*collisionKey !== null && revealedKey === collisionKey,\s*\);/,
      "visibility requires the stored key to match the current prompt in the same render — no effect-timing flash",
    );
    assert.match(
      script,
      /\$effect\(\(\) => \{\s*if \(revealedKey !== null && revealedKey !== collisionKey\) \{\s*revealedKey = null;/,
      "stale reveal state is pruned after close or identity change",
    );
    assert.match(
      script,
      /function toggleFilename\(\) \{\s*if \(collisionKey === null\) return;\s*revealedKey = filenameRevealed \? null : collisionKey;\s*\}/,
      "toggling only flips state for the current collision key; hiding sets it null",
    );
    // Phase is deliberately not part of the key, so the same prompt keeps
    // its reveal state across pending → submitting → error updates.
    const keyBlock = script.slice(script.indexOf("const collisionKey"), script.indexOf("let revealedKey"));
    assert.ok(!keyBlock.includes("phase"), "ordinary phase updates must preserve same-prompt reveal state");
  });

  it("never sends the filename to logging or IPC and keeps the decision contract", () => {
    assert.doesNotMatch(dialog, /console\./, "the dialog must not log");
    const toggle = script.match(/function toggleFilename\(\) \{([\s\S]*?)\n  \}/)?.[1] ?? "";
    assert.ok(!toggle.includes("onchoose") && !toggle.includes("onunsupported") && !toggle.includes("ondismiss"),
      "revealing must not invoke any callback");
    const choose = script.match(/function choose\(action: CollisionAction\) \{([\s\S]*?)\n  \}/)?.[1] ?? "";
    assert.match(choose, /onchoose\(action\)/, "decisions send only the action, never the filename");

    // Preserved behaviour: safe initial focus, native/fallback handling,
    // one-use disabled actions, and the replacement backup/TOCTOU wording.
    assert.match(dialog, /cancelButton\?\.focus\(\)/);
    assert.match(dialog, /aria-labelledby="collision-title"/);
    assert.match(dialog, /aria-describedby="collision-desc"/);
    assert.match(dialog, /oncancel=\{handleCancel\}/);
    assert.match(dialog, /onkeydown=\{handleKeydown\}/);
    assert.match(dialog, /disabled=\{!pending\}/);
    assert.match(dialog, /moved aside to a backup beside it/);
    assert.match(dialog, /If the existing file changes first, the replace is refused/);
    assert.match(dialog, /role="alert"/);
    assert.match(dialog, /role="status"/);
  });
});
