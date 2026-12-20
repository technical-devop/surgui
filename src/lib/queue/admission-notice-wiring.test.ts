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
    assert.ok(template.includes("Attempt {notice.attempt} · {admissionEntryLabel(notice)}"));
    assert.ok(template.includes("Intent: initial admission was recorded, but the add result is unclear."));
    assert.ok(template.includes("Committed: initial admission was recorded, but this does not prove the download is running or the file is safe."));
    assert.ok(template.includes("Inconclusive: status cannot be determined. Checking status did not retry, add, or delete anything."));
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
    assert.match(template, /aria-label=\{`Check status for attempt \$\{notice\.attempt\}, \$\{admissionEntryLabel\(notice\)\}`\}/);
    assert.match(template, /aria-label=\{`Dismiss admission notice for attempt \$\{notice\.attempt\}, \$\{admissionEntryLabel\(notice\)\}`\}/);
    assert.ok(!template.includes("{notice.line}"));
    assert.ok(!template.includes("{notice.url}"));
    assert.ok(!template.includes("{notice.id}"));
    assert.match(src, /function handleCheckAdmission\(handle: string\)/);
    assert.match(src, /controller\.checkAdmissionStatus\(handle\)/);
    assert.match(src, /function handleDismissAdmission\(handle: string\)/);
    assert.match(src, /controller\.dismissAdmission\(handle\)/);
    const dismissHandler = src.slice(
      src.indexOf("function handleDismissAdmission"),
      src.indexOf("function handleDismissAdmission") + 220,
    );
    assert.ok(!dismissHandler.includes("addUrl"));
    assert.ok(!dismissHandler.includes("restoreUnconfirmed"));
    assert.ok(!dismissHandler.includes("unconfirmedLines"));
  });

  it("uses one-based user batch entry labels and preserves a distinct single add label", () => {
    const src = fs.readFileSync(appPath, "utf8");
    const template = templateOf(src);
    assert.match(src, /function admissionEntryLabel\(notice: AdmissionNotice\): string \{/);
    assert.ok(src.includes('return notice.singleAdd ? "single add" : `batch entry ${notice.batchIndex + 1}`;'));
    assert.ok(template.includes("Attempt {notice.attempt} · {admissionEntryLabel(notice)}"));
    assert.ok(template.includes("aria-label={`Check status for attempt ${notice.attempt}, ${admissionEntryLabel(notice)}`}"));
    assert.ok(template.includes("aria-label={`Dismiss admission notice for attempt ${notice.attempt}, ${admissionEntryLabel(notice)}`}"));
    assert.ok(!template.includes("batch entry index {notice.batchIndex}"));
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
  });
});
