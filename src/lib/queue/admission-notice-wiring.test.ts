import { describe, it } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const here = path.dirname(fileURLToPath(import.meta.url));
const appPath = path.join(here, "..", "App.svelte");
const controllerPath = path.join(here, "native-controller.ts");

function templateOf(src: string): string {
  return src.slice(src.indexOf("</script>"));
}

describe("admission status and dismiss wiring", () => {
  it("renders initial admission notices in the existing App add surface with accessible controls", () => {
    const src = fs.readFileSync(appPath, "utf8");
    const template = templateOf(src);
    assert.match(src, /snapshot\.admissionNotices \?\? \[\]/);
    assert.match(src, /admissionNotices\.length > 0/);
    assert.match(template, /\{#each admissionNotices as notice \(notice\.handle\)\}/);
    assert.ok(template.includes("Attempt {notice.attempt}</p>"));
    assert.ok(template.includes("Initial add attempts could not be confirmed. A matching status record may belong to an earlier attempt; it does not prove this request was admitted, is running, or that its file is safe. Checking status never retries, adds, or deletes. Reveal link can show the original request, if available. Do not resend based on status alone. Unconfirmed links remain separate until you explicitly restore them."));
    assert.ok(template.includes("Historical advisory: a matching intent record may belong to an earlier attempt. It cannot prove this attempt was admitted; the add result is unclear. Check status does not retry, add, or delete anything."));
    assert.ok(template.includes("Historical advisory: a matching committed record may belong to an earlier attempt. It cannot prove this attempt was admitted, is running, or that the file is safe. Check status does not retry, add, or delete anything."));
    assert.ok(template.includes("Inconclusive: status cannot be determined. Checking status did not retry, add, or delete anything."));
    assert.ok(!template.includes("Intent: initial admission was recorded"));
    assert.ok(!template.includes("Committed: initial admission was recorded"));
    assert.ok(!template.includes("Nothing was retried, added, or deleted"));
    assert.ok(template.includes("Status unavailable after the connection changed."));
    assert.ok(template.includes("Check status"));
    assert.ok(template.includes("Dismiss"));
    assert.match(template, /onclick=\{\(\) => handleCheckAdmission\(notice\.handle\)\}/);
    assert.match(template, /onclick=\{\(\) => handleDismissAdmission\(notice\.handle\)\}/);
    assert.match(template, /disabled=\{!notice\.available \|\| notice\.checking \|\| notice\.dismissing\}/);
    assert.match(template, /disabled=\{notice\.dismissing \|\| notice\.checking\}/);
    assert.match(template, /aria-busy=\{notice\.checking \? "true" : undefined\}/);
    assert.match(template, /aria-busy=\{notice\.dismissing \? "true" : undefined\}/);
    assert.ok(template.includes("aria-label={`Check status for admission warning ${notice.attempt}`}"));
    assert.ok(template.includes("aria-label={`Dismiss admission warning ${notice.attempt}`}"));
    assert.ok(!template.includes("{notice.line}"));
    assert.ok(!template.includes("{notice.url}"));
    assert.ok(!template.includes("{notice.id}"));
    assert.match(src, /function handleCheckAdmission\(handle: string\)/);
    assert.match(src, /controller\.checkAdmissionStatus\(handle\)/);
    assert.match(src, /async function handleDismissAdmission\(handle: string\): Promise<void>/);
    assert.match(src, /await controller\.dismissAdmission\(handle\)/);
    const dismissStart = src.indexOf("async function handleDismissAdmission");
    const dismissEnd = src.indexOf("function handleCollisionChoose", dismissStart);
    const dismissHandler = src.slice(dismissStart, dismissEnd);
    assert.ok(!dismissHandler.includes("controller.add"));
    assert.ok(!dismissHandler.includes("controller.checkAdmissionStatus"));
    assert.ok(!dismissHandler.includes("restoreUnconfirmed"));
    assert.ok(!dismissHandler.includes("unconfirmedLines"));
  });

  it("does not present attempt and batch index as a unique saved-link association", () => {
    const src = fs.readFileSync(appPath, "utf8");
    const template = templateOf(src);
    assert.ok(!src.includes("admissionEntryLabel"));
    assert.ok(template.includes("Attempt {notice.attempt}</p>"));
    assert.ok(template.includes("Reveal link can show the original request, if available."));
    assert.ok(template.includes("Do not resend based on status alone."));
    assert.ok(template.includes("Outcome unclear. Reveal link can show the original request, if available. Status alone does not confirm it was admitted. Check status does not retry, add, or delete anything."));
    assert.ok(!template.includes("batch entry"));
    assert.ok(!template.includes("batchIndex"));
    assert.ok(!template.includes("single add"));
    assert.ok(template.includes("aria-label={`Check status for admission warning ${notice.attempt}`}"));
    assert.ok(template.includes("aria-label={`Dismiss admission warning ${notice.attempt}`}"));
    assert.ok(template.includes("Unconfirmed links remain separate until you explicitly restore them."));
  });

  it("does not use contradictory saved-link copy now that Reveal link can show the original request, if available", () => {
    const src = fs.readFileSync(appPath, "utf8");
    const template = templateOf(src);
    assert.ok(!template.includes("saved link not identified"));
    assert.ok(!template.includes("This warning cannot identify which saved link it belongs to"));
    assert.ok(!template.includes("cannot identify which saved link it belongs to"));
  });

  it("moves focus after an explicit admission dismissal and tags notice controls", () => {
    const src = fs.readFileSync(appPath, "utf8");
    const template = templateOf(src);
    assert.match(src, /import \{ focusAfterAdmissionDismiss \} from "\.\/queue\/admission-focus";/);
    assert.ok(src.includes("await tick();"));
    assert.ok(src.includes("focusAfterAdmissionDismiss(handle, {"));
    assert.ok(src.includes("data-admission-action=\"check\""));
    assert.ok(src.includes("data-admission-action=\"dismiss\""));
    assert.ok(src.includes("data-admission-handle={notice.handle}"));
    assert.ok(src.includes("addInput: addUrlInput"));
  });

  it("controller exposes bounded safe notices and epoch-fenced check and dismiss paths", () => {
    const src = fs.readFileSync(controllerPath, "utf8");
    assert.ok(src.includes("export interface AdmissionNotice"));
    assert.ok(src.includes("admissionNotices?: AdmissionNotice[]"));
    assert.ok(src.includes("private admissionNoticeList(): AdmissionNotice[]"));
    assert.ok(src.includes("async dismissAdmission(handle: string): Promise<boolean>"));
    assert.ok(src.includes('this.invoke("check_correlated_admission", { id })'));
    assert.ok(src.includes('this.invoke("release_correlated_admission", { id })'));
    assert.ok(src.includes("batchIndex,"));
    assert.ok(src.includes("singleAdd: binding.singleAdd"));
    assert.ok(src.includes("ADMISSION_DISMISS_TIMEOUT_MESSAGE"));
    assert.ok(src.includes("this.state.connectionSeq = this.epoch"));
    assert.ok(src.includes("if (this.epoch !== epoch)"));
    assert.ok(src.includes("admissionIpcTimeoutMs"));
    assert.ok(src.includes("raceAdmissionIpc"));
    assert.ok(src.includes("admissionCheckIpcOutstanding"));
    assert.ok(src.includes("handleAdmissionConnectionChange"));
    assert.ok(src.includes('binding.check = "inconclusive";'));
  });
});
