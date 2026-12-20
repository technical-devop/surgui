import { describe, it } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { NativeQueueController, type NativeState } from "./native-controller.ts";

const SIGNED_A = "https://cdn.example.test/a%2Fb.iso?X-Amz-Signature=AbC%2B123&token=secret-a";
const SIGNED_B = "https://cdn.example.test/b.iso?X-Amz-Signature=DeF%2B456&token=secret-b";
const INVALID = "ftp://example.test/bad.iso?token=secret-invalid";
const TAIL = "https://cdn.example.test/tail.iso?token=secret-tail";
type Call = { command: string; args?: Record<string, unknown> };
type Handler = (command: string, args?: Record<string, unknown>) => unknown;

function fixtureId(n: number): string {
  return `01234567-89ab-4cde-8fab-${n.toString(16).padStart(12, "0")}`;
}

function setup(handler: Handler) {
  const calls: Call[] = [];
  const snapshots: NativeState[] = [];
  const invoke = async (command: string, args?: Record<string, unknown>): Promise<unknown> => {
    calls.push({ command, args });
    if (command === "list_downloads_snapshot") return { epoch: 1, streamSeq: 0, items: [] };
    if (command === "disconnect_surge") return undefined;
    return handler(command, args);
  };
  const controller = new NativeQueueController(
    invoke,
    (state) => snapshots.push(state),
    60_000,
  );
  controller.state.phase = "connected";
  controller.state.managed = true;
  return { controller, calls, snapshots };
}

const count = (calls: Call[], command: string) =>
  calls.filter((call) => call.command === command).length;

function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

async function waitFor(predicate: () => boolean): Promise<void> {
  for (let i = 0; i < 100; i++) {
    if (predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 1));
  }
  throw new Error("timed out waiting for condition");
}

describe("admission original-link reveal", () => {
  it("keeps the exact original link out of public state until reveal and scrubs it on confirmed dismiss", async () => {
    let sequence = 0;
    const { controller: c, calls, snapshots } = setup((command) => {
      if (command === "reserve_correlated_admission") return { id: fixtureId(++sequence) };
      if (command === "add_correlated_admission") {
        throw new Error(`lost ${SIGNED_A} ${fixtureId(1)} token-secret`);
      }
      if (command === "release_correlated_admission") return undefined;
      throw new Error("unexpected command");
    });
    try {
      await c.addBatch(SIGNED_A, false);
      const notice = c.state.admissionNotices![0];
      assert.ok(notice);
      assert.equal(c.revealAdmissionLink("missing"), null);
      assert.ok(!JSON.stringify(c.state).includes(SIGNED_A));
      assert.ok(!JSON.stringify(c.state).includes("X-Amz-Signature"));
      assert.ok(!JSON.stringify(snapshots).includes(SIGNED_A));
      assert.ok(!JSON.stringify(snapshots).includes("token-secret"));

      assert.equal(c.revealAdmissionLink(notice.handle), SIGNED_A);
      assert.equal(c.revealAdmissionLink(notice.handle), SIGNED_A);
      assert.ok(!JSON.stringify(c.state).includes(SIGNED_A));
      assert.ok(!JSON.stringify(c.admissionNotices()).includes(SIGNED_A));
      assert.equal(count(calls, "add_correlated_admission"), 1);
      assert.equal(count(calls, "check_correlated_admission"), 0);
      assert.equal(count(calls, "release_correlated_admission"), 0);

      assert.equal(await c.dismissAdmission(notice.handle), true);
      assert.equal(c.revealAdmissionLink(notice.handle), null);
      assert.deepEqual(c.state.admissionNotices, []);
      assert.equal(count(calls, "release_correlated_admission"), 1);
      assert.equal(count(calls, "add_correlated_admission"), 1);
      assert.equal(count(calls, "check_correlated_admission"), 0);
      assert.ok(!JSON.stringify([c.state, snapshots]).includes(SIGNED_A));
    } finally {
      c.dispose();
    }
  });

  it("keeps a secret URL path private in public batch projection until exact reveal is called", async () => {
    let sequence = 0;
    const pathSecret = "https://cdn.example.test/private/PATH_SECRET_ABC/file.iso";
    const malformed = "https://[bad?token=PATH_MALFORMED_SECRET";
    const { controller: c, snapshots } = setup((command) => {
      if (command === "reserve_correlated_admission") return { id: fixtureId(++sequence) };
      if (command === "add_correlated_admission") throw new Error("lost");
      throw new Error("unexpected command");
    });
    try {
      const result = await c.addBatch(pathSecret, false);
      assert.equal(result.results[0].index, 0);
      assert.equal(result.results[0].line, "Link 1");
      assert.equal(result.results[0].status, "ambiguous");
      assert.deepEqual(result.unconfirmed, [pathSecret], "exact raw unconfirmed stays private");
      const notice = c.state.admissionNotices![0];
      assert.ok(notice);
      assert.equal(c.revealAdmissionLink("missing"), null);
      assert.ok(!JSON.stringify(result.results).includes("PATH_SECRET_ABC"));
      assert.ok(!JSON.stringify(result.results).includes("cdn.example.test"));
      assert.ok(!JSON.stringify(c.state).includes("PATH_SECRET_ABC"));
      assert.ok(!JSON.stringify(c.state).includes("cdn.example.test"));
      assert.ok(!JSON.stringify(snapshots).includes("PATH_SECRET_ABC"));

      assert.equal(c.revealAdmissionLink(notice.handle), pathSecret);
      assert.ok(!JSON.stringify(c.state).includes("PATH_SECRET_ABC"));
      assert.ok(!JSON.stringify(c.state.admissionNotices).includes("PATH_SECRET_ABC"));

      const malformedResult = await c.addBatch(malformed, false);
      assert.equal(malformedResult.results[0].line, "Link 1");
      assert.equal(malformedResult.results[0].status, "invalid");
      assert.deepEqual(malformedResult.recoverable, [malformed]);
      assert.ok(!JSON.stringify(malformedResult.results).includes("PATH_MALFORMED_SECRET"));
      assert.ok(!JSON.stringify(c.state).includes("PATH_MALFORMED_SECRET"));
    } finally {
      c.dispose();
    }
  });

  it("reveals distinct exact links for mixed batches, repeated URLs and identical entry indices across reconnect", async () => {
    let sequence = 0;
    const { controller: c, calls } = setup((command) => {
      if (command === "reserve_correlated_admission") return { id: fixtureId(++sequence) };
      if (command === "add_correlated_admission") throw new Error("lost");
      throw new Error("unexpected command");
    });
    try {
      await c.addBatch(`${INVALID}\n${SIGNED_A}\n${TAIL}`, false);
      await c.addBatch(`${INVALID}\n${SIGNED_B}\n${TAIL}`, false);
      await c.addBatch(`${INVALID}\n${SIGNED_A}\n${TAIL}`, false);
      const notices = c.state.admissionNotices!;
      assert.equal(notices.length, 3);
      assert.deepEqual(
        notices.map((notice) => notice.batchIndex),
        [1, 1, 1],
      );
      assert.equal(new Set(notices.map((notice) => notice.handle)).size, 3);
      assert.equal(c.revealAdmissionLink(notices[1].handle), SIGNED_B);
      assert.equal(c.revealAdmissionLink(notices[0].handle), SIGNED_A);
      assert.equal(c.revealAdmissionLink(notices[2].handle), SIGNED_A);

      await c.disconnect();
      const stale = c.state.admissionNotices!;
      assert.equal(stale.length, 3);
      assert.ok(stale.every((notice) => !notice.available));
      const callsAfterDisconnect = calls.length;
      assert.equal(c.revealAdmissionLink(stale[2].handle), SIGNED_A);
      assert.equal(c.revealAdmissionLink(stale[1].handle), SIGNED_B);
      assert.equal(c.revealAdmissionLink(stale[0].handle), SIGNED_A);
      assert.equal(calls.length, callsAfterDisconnect);
      assert.equal(count(calls, "add_correlated_admission"), 3);
      assert.equal(count(calls, "release_correlated_admission"), 0);
      assert.equal(count(calls, "check_correlated_admission"), 0);
      assert.ok(!JSON.stringify(c.state).includes(SIGNED_A));
      assert.ok(!JSON.stringify(c.state).includes(SIGNED_B));
    } finally {
      c.dispose();
    }
  });

  it("never lets a late add reply reattach a link after reconnect dismissal", async () => {
    let sequence = 0;
    const pendingAdd = deferred<unknown>();
    const { controller: c, calls, snapshots } = setup((command) => {
      if (command === "reserve_correlated_admission") return { id: fixtureId(++sequence) };
      if (command === "add_correlated_admission") return pendingAdd.promise;
      if (command === "check_correlated_admission") return { advisory: true, status: "committed" };
      if (command === "release_correlated_admission") {
        throw new Error("replacement connection must not receive release");
      }
      throw new Error("unexpected command");
    });
    try {
      const pending = c.addBatch(SIGNED_A, false);
      await waitFor(() => count(calls, "add_correlated_admission") === 1);
      await c.disconnect();
      const handle = c.state.admissionNotices![0].handle;
      assert.equal(c.revealAdmissionLink(handle), SIGNED_A);
      assert.equal(await c.dismissAdmission(handle), true);
      assert.equal(c.revealAdmissionLink(handle), null);
      assert.deepEqual(c.state.admissionNotices, []);

      pendingAdd.resolve({ status: "queued" });
      await pending;
      await new Promise((resolve) => setTimeout(resolve, 0));
      assert.deepEqual(c.state.admissionNotices, []);
      assert.equal(c.revealAdmissionLink(handle), null);
      assert.equal(count(calls, "add_correlated_admission"), 1);
      assert.equal(count(calls, "release_correlated_admission"), 0);
      assert.equal(count(calls, "check_correlated_admission"), 0);
      assert.ok(!JSON.stringify([c.state, snapshots]).includes(SIGNED_A));
    } finally {
      pendingAdd.resolve(undefined);
      c.dispose();
    }
  });

  it("does not reveal an initial link for a later collision-decision ambiguity", async () => {
    const { controller: c, calls } = setup((command) => {
      if (command === "reserve_correlated_admission") return { id: fixtureId(1) };
      if (command === "add_correlated_admission") {
        return {
          status: "collision",
          collision: { handle: "challenge-handle", filename: "file.iso" },
        };
      }
      if (command === "release_correlated_admission") return undefined;
      if (command === "resolve_download_collision") throw new Error(`lost ${SIGNED_A}`);
      throw new Error("unexpected command");
    });
    try {
      const batch = c.addBatch(SIGNED_A, false);
      await waitFor(() => c.state.collision?.phase === "pending");
      assert.equal(c.resolveCollision("download_anyway"), true);
      const result = await batch;
      assert.equal(result.results[0].status, "ambiguous");
      assert.deepEqual(c.state.admissionNotices, []);
      assert.equal(c.revealAdmissionLink("admission-1"), null);
      assert.equal(count(calls, "add_correlated_admission"), 1);
      assert.equal(count(calls, "check_correlated_admission"), 0);
      assert.ok(!JSON.stringify(c.state).includes(SIGNED_A));
    } finally {
      c.dispose();
    }
  });

  it("fails closed for malformed or unavailable links and never guesses", async () => {
    let sequence = 0;
    const malformed = "https://example.test/bad link?token=secret-malformed";
    const tooLong = `https://example.test/too-long?token=${"a".repeat(9000)}`;
    const { controller: c, calls, snapshots } = setup((command) => {
      if (command === "reserve_correlated_admission") return { id: fixtureId(++sequence) };
      if (command === "add_correlated_admission") throw new Error("lost");
      throw new Error("unexpected command");
    });
    try {
      const batch = await c.addBatch(`${INVALID}\n${malformed}\n${tooLong}`, false);
      assert.deepEqual(
        batch.results.map((entry) => entry.status),
        ["invalid", "invalid", "invalid"],
      );
      assert.equal(c.state.admissionNotices?.length, 0);
      assert.equal(count(calls, "add_correlated_admission"), 0);

      assert.equal(await c.add(malformed), false);
      const notice = c.admissionNotices()[0];
      assert.ok(notice);
      const handle = notice.handle;
      assert.equal(c.revealAdmissionLink(handle), null);
      assert.equal(c.revealAdmissionLink("admission-999"), null);
      assert.equal(count(calls, "add_correlated_admission"), 1);
      assert.equal(count(calls, "check_correlated_admission"), 0);
      assert.ok(!JSON.stringify([c.state, snapshots]).includes("secret-malformed"));
      assert.ok(!JSON.stringify([c.state, snapshots]).includes("secret-invalid"));
    } finally {
      c.dispose();
    }
  });

  it("bounds retained links to the notice cap and scrubs all links on disposal", async () => {
    let sequence = 0;
    const { controller: c, calls } = setup((command) => {
      if (command === "reserve_correlated_admission") return { id: fixtureId(++sequence) };
      if (command === "add_correlated_admission") throw new Error("lost");
      if (command === "release_correlated_admission") return undefined;
      throw new Error("unexpected command");
    });
    try {
      for (let index = 0; index < 32; index++) {
        assert.equal(
          await c.add(`https://example.test/item-${index}.iso?secret=link-${index}`),
          false,
        );
      }
      const notices = c.state.admissionNotices!;
      assert.equal(notices.length, 32);
      assert.equal(
        c.revealAdmissionLink(notices[0].handle),
        "https://example.test/item-0.iso?secret=link-0",
      );
      assert.equal(
        c.revealAdmissionLink(notices[31].handle),
        "https://example.test/item-31.iso?secret=link-31",
      );
      assert.equal(await c.add("https://example.test/overflow.iso?secret=overflow"), false);
      assert.equal(c.state.admissionNotices?.length, 32);
      assert.equal(count(calls, "add_correlated_admission"), 32);

      assert.equal(await c.dismissAdmission(notices[0].handle), true);
      assert.equal(c.revealAdmissionLink(notices[0].handle), null);
      const surviving = c.state.admissionNotices![0].handle;
      c.dispose();
      assert.equal(c.revealAdmissionLink(surviving), null);
      assert.deepEqual(c.state.admissionNotices, []);
      assert.ok(!JSON.stringify(c.state).includes("secret=link-"));
    } finally {
      c.dispose();
    }
  });

  it("preserves hostile URL bytes exactly for plain-text reveal while keeping state sanitized", async () => {
    let sequence = 0;
    const hostile =
      "https://signed.example.test/file.iso?token=<script>alert(1)</script>&x=\"'><img/src=x/onerror=alert(1)>";
    const { controller: c, snapshots } = setup((command) => {
      if (command === "reserve_correlated_admission") return { id: fixtureId(++sequence) };
      if (command === "add_correlated_admission") throw new Error("lost");
      throw new Error("unexpected command");
    });
    try {
      await c.addBatch(hostile, false);
      const notice = c.state.admissionNotices![0];
      assert.equal(c.revealAdmissionLink(notice.handle), hostile);
      assert.equal(c.revealAdmissionLink(notice.handle), hostile);
      assert.ok(!JSON.stringify(c.state).includes("script"));
      assert.ok(!JSON.stringify(snapshots).includes("script"));
    } finally {
      c.dispose();
    }
  });
});

describe("admission link reveal App wiring", () => {
  const here = path.dirname(fileURLToPath(import.meta.url));
  const appSrc = fs.readFileSync(path.join(here, "..", "App.svelte"), "utf8");
  const template = appSrc.slice(appSrc.indexOf("</script>"));

  it("renders an explicit warning, reveal/hide toggle, fail-closed text and a plain-text non-link panel", () => {
    const start = template.indexOf("{#if admissionNotices.length > 0}");
    const admissionTemplate = template.slice(start, template.indexOf("</ul>", start));
    assert.ok(start >= 0 && admissionTemplate.length > 0);
    assert.ok(
      admissionTemplate.includes(
        "Warning: revealing shows the full original link for this attempt as plain text. Links can contain secrets and can be visible to anyone viewing this screen.",
      ),
    );
    assert.ok(admissionTemplate.includes("Original link unavailable."));
    assert.ok(admissionTemplate.includes('class="admission-link-value">{revealedAdmissionLinks[notice.handle]}</p>'));
    assert.ok(admissionTemplate.includes('onclick={() => handleToggleAdmissionLink(notice.handle)}'));
    assert.ok(admissionTemplate.includes('aria-describedby={`admission-link-warning-${notice.handle}`}'));
    assert.ok(
      admissionTemplate.includes(
        'aria-label={isAdmissionLinkShown(notice.handle) ? `Hide link for admission warning ${notice.attempt}` : `Reveal link for admission warning ${notice.attempt}`}',
      ),
    );
    assert.ok(admissionTemplate.includes('"Hide link" : "Reveal link"'));
    assert.ok(!admissionTemplate.includes("{@html"));
    assert.ok(!admissionTemplate.includes("href="));
    assert.ok(!admissionTemplate.includes("<a "));
    assert.ok(!admissionTemplate.includes("title="));
    assert.ok(!/aria-label=\{?[^}\n]*revealedAdmissionLinks/.test(admissionTemplate));
    assert.ok(!/data-[^=]*=\{?[^}\n]*revealedAdmissionLinks/.test(admissionTemplate));
  });

  it("uses only a local reveal read and clears UI state on hide, dismiss and new notices", () => {
    const toggleStart = appSrc.indexOf("function handleToggleAdmissionLink");
    const toggleEnd = appSrc.indexOf("function handleCheckAdmission", toggleStart);
    const toggleBody = appSrc.slice(toggleStart, toggleEnd);
    assert.ok(toggleBody.includes("controller.revealAdmissionLink(handle)"));
    assert.ok(!toggleBody.includes("checkAdmissionStatus"));
    assert.ok(!toggleBody.includes("dismissAdmission"));
    assert.ok(!toggleBody.includes("addBatch"));
    assert.ok(!toggleBody.includes("restoreUnconfirmed"));
    assert.ok(!toggleBody.includes("controller.add"));
    assert.ok(!toggleBody.includes("invoke"));

    const dismissStart = appSrc.indexOf("async function handleDismissAdmission");
    const dismissEnd = appSrc.indexOf("function handleCollisionChoose", dismissStart);
    const dismissBody = appSrc.slice(dismissStart, dismissEnd);
    assert.ok(dismissBody.includes("clearRevealedAdmissionLink(handle);"));

    assert.ok(appSrc.includes("if (hasNewNotice)"));
    assert.ok(appSrc.includes("revealedAdmissionLinks = {};"));
    assert.ok(appSrc.includes("delete next[handle];"));
    assert.ok(!template.includes("{@html"));
    assert.ok(!appSrc.includes("navigator.clipboard"));
    assert.ok(!appSrc.includes("localStorage"));
    assert.ok(!appSrc.includes("sessionStorage"));
    assert.ok(!appSrc.includes("console."));
  });
});
