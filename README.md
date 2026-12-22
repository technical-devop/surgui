# Surgui

Unofficial desktop GUI for Surge, the download daemon. Built with Tauri + Svelte.

This is a **third-party controller**, not part of the Surge upstream project and not
affiliated with it. It targets the Surge v0.13.1 API. The app bundles a patched Surge v0.13.1 daemon for Windows x64 and Linux x64. It starts the daemon automatically on 127.0.0.1:1700 over TLS and stops its owned daemon on disconnect or exit. If the port is occupied, startup fails rather than using an unrelated listener.

## Scope

- Native Tauri app for Windows x64 and Linux x64. The bundled daemon starts automatically; advanced manual connection accepts an endpoint URL and bearer token.
- Add one or more URLs through the UI (one per line, up to 100 per batch); the app
  submits them strictly one at a time through the same single-add path. Pause,
  resume, and remove with an in-app confirmation step.
- Managed credentials are generated per launch and passed to the child process environment, not the UI, disk, arguments, or logs. Local processes with sufficient privileges may inspect that environment.
- Remote endpoints must use HTTPS. Plain HTTP is loopback-only (e.g. `localhost`, or
  an SSH tunnel to the daemon host).
- Browser preview is sample-only and never connects to a daemon.
- **Open a completed download's containing folder**: only on the owned bundled
  (managed) daemon connection. The daemon-reported destination is validated
  locally and rejected when it is unsupported, non-local, or unsafe, then the
  containing folder opens in the platform file manager. The check is best-effort
  and fail-closed; it does not guarantee the path is physically local.
- **Global download speed limit**: entered in decimal MB/s (1 MB = 1,000,000
  bytes), where `0` means unlimited. Managed bundled-daemon connection only; if a
  write's outcome cannot be confirmed, speed control stays disabled until the
  app restarts.
- **Automatic MD5 + SHA-256**: an optional per-batch checkbox (backed by an
  app-wide persistent default that starts `false`) hashes each positively
  acknowledged queued download after the managed daemon fully finalizes it and
  any post-download hook has finished. Both full digests are shown. This is
  available only on the owned bundled managed-daemon connection. See
  [Automatic MD5 + SHA-256](#automatic-md5--sha-256-managed-daemon-only).
- **Daemon max simultaneous downloads**: reads and saves
  `network.max_concurrent_downloads` (1–10; daemon default 3). Saving requires
  the bundled managed-daemon connection. The setting is persisted by the daemon,
  but Surge applies it only after a daemon restart; the app never restarts the
  daemon automatically and does not claim a live effect. The write uses the
  pinned `PATCH /settings` change contract with the loaded value as `before`, so
  a concurrent settings change is rejected instead of overwritten. An
  unconfirmed write disables this control until the app restarts to avoid unsafe
  retries.
- **Default download folder**: reads and saves
  `general.default_download_dir` (empty means the daemon's current directory).
  Saving requires the bundled managed-daemon connection; manual connections are
  read-only and the folder picker is disabled there because a remote daemon's
  filesystem is not this machine's. Empty is allowed; a non-empty value must
  be an existing directory on the daemon host (the daemon rejects it with 400
  otherwise). No restart is needed: new downloads use the saved folder while
  already-queued downloads keep the destination resolved at add time. The
  write uses the same pinned `PATCH /settings` `before` contract, so a
  concurrent change returns 409 instead of being overwritten. An unconfirmed
  write disables settings writes until the app restarts; nothing is retried
  automatically and the daemon is never restarted by the app. **Browse…**
  opens the native folder picker (`@tauri-apps/plugin-dialog` /
  `tauri-plugin-dialog`, `dialog:allow-open` capability; no shell is spawned)
  on managed local connections only. Cancelling the dialog leaves the draft
  untouched; a pick only fills the typed field and still requires **Save
  folder**. Typing or pasting the daemon-side path remains available as a
  fallback.

## Attempt identity, retirement, and safe removal

Every new daemon add attempt receives a fresh immutable job ID (the existing
UUID format) even when the same URL already has completed, paused, failed, or
legacy history. Caller-provided `?id=` values remain API-compatible for fresh
IDs. Enqueue, resume, batch resume, cancel, and removal serialize through a
common per-attempt authority; immediately before scheduler admission the daemon
rechecks the ID against the live scheduler, persisted master/detail state, and
a durable create-only attempt retirement registry. An ID that is live, already
persisted (including legacy rows), pending retirement, or retired is rejected
with HTTP 409 instead of overwriting or recreating a record. If the identity
registry or persisted store cannot be read or durably updated, admission and
resume fail closed. Resume keeps the existing attempt ID (it is not a new
attempt) and is rejected when the record is gone, retiring, pending removal, or
retired. Pending and retired identities survive daemon restart, so a stale
request after restart cannot target a recreated ID.

Cancellation marks retiring authority before removing the scheduler slot and
keeps that authority until the worker completes its post-outcome processing
(including retry decisions and event delivery, including an in-flight queued
retry announcement). A canceled worker does not requeue a retry or persist a
late error event, and worker completion alone is never treated as terminal
settlement. Removal requires full scheduler settlement (no active, queued,
canceling/unconfirmed, or finalizing work). Cancel returns success only after
the lifecycle worker confirms durable retirement; successful event publication
is not treated as persistence. A nil/stopped event bus, publish failure,
unsettled worker, or failed durable delete returns an explicit unconfirmed error
(HTTP 409) and leaves the record/identity for safe retry. The lifecycle worker
first durably records a pending retirement marker, then validates the master
list with a strict non-destructive parser before deleting only the persisted
queue record and resume metadata. Unsupported/corrupt master versions fail
closed before any mutation and preserve history/detail bytes; admission rejects
them rather than treating them as empty. If the delete fails, the pending
marker and record remain and a later removal retry is allowed; only a durable
delete upgrades the identity to retired. On owner startup, pending tombstones
are replayed idempotently (including tombstones whose record/detail is already
missing) and upgrade to retired only after the metadata delete is confirmed;
read/write/durability errors fail startup closed and preserve the pending
marker. Parent-directory sync is attempted where supported and reported as
uncertain/fail-closed where it cannot be guaranteed; this is a process-crash
aid, not a power-loss ordering claim. Delayed queued/started/paused/error/
completion events for retiring or retired attempts are ignored. Queue and
resume announcements are published from the scheduler's non-lock-holding
pre-start reservation under the bounded per-attempt publication authority before
the task is runnable. Queued enqueue durably commits admission before publishing
the queued event; if that publication fails, the scheduler removes the
reservation without starting the task and returns an explicit sanitized
committed-but-not-scheduled error while retaining the committed admission state,
persisted queued record/header metadata, and byte-identical working reservation
(no rollback or restart/resume enforcement is claimed for that committed row).
A failed resumed publication propagates out of the admission callback: the
scheduler removes the reservation without starting the task and retains the
paused record and working bytes. Resume also checks admission state under the
per-attempt authority before validating detail, extracting paused config,
publishing EventResumed, or admitting to the scheduler. A record marked
`AdmissionManaged` resumes only when admission is `committed` with confirmed
directory sync; missing whole registry, missing entry, intent, corrupt or
unreadable registry, and sync uncertainty return a stable sanitized error that
preserves `errors.Is` classification and omits paths while leaving master,
detail, and working bytes unchanged and starting no event or worker. Legacy
unmarked records keep empty-or-committed behavior, but intent state and
admission-registry errors are rejected for any ID. The same guard applies to
explicit `Resume`/`ResumeBatch` and automatic startup selection; the guard is
not conflated with `auto_resume`. Startup selection is logic-only (no visual
UI/control changes and no claim of user-visible recovery): paused records
follow `general.auto_resume`; queued records marked `AdmissionManaged` also
follow `general.auto_resume`, so setting off never auto-schedules them and
setting on still requires durably confirmed committed admission (intent,
missing, corrupt, or sync-uncertain admission never schedules); legacy
unmarked queued records retain existing unconditional queue resume. Explicit
manual `Resume`/`ResumeBatch` remains independent of the setting. Headless and
managed servers share `resumePausedDownloads`; TUI startup computes its
`ResumeBatch` selection after settings are applied. `--no-resume` semantics are
preserved: standard server `--no-resume` still skips the startup pass, and TUI
`--no-resume` still disables AutoResume (which now also suppresses
admission-managed queued records) while legacy unmarked queued behavior is
unchanged. `DownloadStatus`/`/list` expose only the non-sensitive
`admission_managed` and optional `scheduler_member` booleans (`true`/`false`;
absent `admission_managed` means provenance unknown and absent
`scheduler_member` means scheduler-membership unknown) and no paths or
admission-registry details. `LocalDownloadService.List` populates
`scheduler_member` from its actual scheduler `GetAll` membership snapshot when
a scheduler is available: known `true` for scheduler entries and known `false`
for persisted-only entries; when no scheduler is available it leaves membership
absent (`nil`) instead of claiming persisted-only. A store listing failure is
propagated as a fixed sanitized error that preserves `errors.Is` causes without
leaking paths, rather than returning a partial successful list. TUI startup and
live event-loss resync use that evidence: known live queued records toggle Pause
and are never auto-resumed, known persisted-only held queued records toggle
Resume and follow the admission/`auto_resume` startup policy, and queued records
with unknown membership (`nil`) are never auto-resumed on startup and manual
toggle neither guesses nor sends Pause/Resume, instead showing a fixed
sanitized actionable unconfirmed-state notice. Known statuses retain Pause or
Resume without automatic fallback or mutation. If a remote TUI receives a
queued record with absent provenance or membership from an older/mixed-version
server, the connection remains available for manual inspection without claiming
exact scheduler control; automatic startup selection suppresses unknown-
provenance and unknown-membership queued records instead of guessing or
disconnecting, and no destructive or fallback action is issued automatically.
Held queued records remain manually resumable only with known persisted-only
membership, and event-loss resync uses the same live status/membership mapping
rather than the startup selector. The scheduler-membership snapshot race
remains, and failed stale Pause/Resume commands remain explicit errors. Focused
startup selection tests cover the shared server startup function and TUI model
`Init`/`ResumeBatch`, manual Pause/Resume key handling, and live resync mapping,
including real
`LocalDownloadService` plus real scheduler fixtures created through the
intended lifecycle route for persisted-only held versus scheduler-resident
queued records on initial view and resync, actual key handling, settings and
mixed-version JSON controls, unknown-membership on/off auto-resume suppression
with blocked manual toggles and visible unconfirmed-state messages, nil-versus-
false membership without a scheduler, sanitized store-failure list/resync
propagation, and an ambiguous enqueue with a
post-rename directory-sync failure followed by store close/reconfigure,
confirmed committed state, and the in-process reopened-store startup selection
path (not a true process restart), using synthetic local HTTP and bounded
worker/handler cleanup on both Linux and Windows with exact no-skip gates. The
full interactive TUI event loop, a full managed-server process, and real
process restart are not launched or exercised by tests; those process-level
limitations are reported rather than claimed verified. Startup
`NormalizeStaleDownloads` and `ValidateIntegrity` run
earlier than this resume guard, read master with the strict nonmutating parser,
and check every row's admission state under the same `masterMu` before any
write, deletion, path validation, or mutation. If any row is `AdmissionManaged`
without durably confirmed `committed` state, any row has intent, any admission
registry read/decode/sync fails, or row IDs are invalid/duplicated, the entire
operation defers with a stable sanitized typed error that preserves
`errors.Is` causes and omits paths; mixed-store cleanup of unrelated legacy rows
is intentionally delayed rather than partially applied, and this deferral is
distinct from completed cleanup/recovery and from manual/auto-resume guards.
Legacy unmarked rows may continue only with no registry entry or durably
confirmed `committed` state. Marker resurrection and public API outcome mapping
remain incomplete and unverified. Resume validates persisted detail before
admission:
unreadable, permission/I/O, corrupt, empty, or misidentified detail fails
closed; missing detail is accepted only for a strict master record with no
recorded hash or progress and no existing working file, while any existing
working file without readable detail or a recorded hash is rejected with its
bytes retained. Resume waits boundedly, without
holding the per-download lock, for an in-flight pause announcement to settle and
fails explicitly if pause publication is pending past the bound or previously
failed, so EventPaused is observed before EventResumed or no resume is admitted.
Pause returns an explicit unconfirmed event error on failed publication and
keeps resume unconfirmed until a later pause publication succeeds. Queued and
resumed events are not observed after completion and EventPaused is observed
before removal, without blocking unrelated progress or teardown. EventRemoved is
accepted only when it carries the per-attempt token of a pending removal request
registered by the current manager; external/stale/legacy removal events are
ignored fail-closed, including after restart, and arbitrary old clients are not
treated as generation-authorized.

Record removal never unlinks completed final files or incomplete/user files,
including `.surge` working files. Startup integrity checks likewise never unlink
`.surge` files, including on a stored hash mismatch: another removed attempt may
have intentionally retained the same pathname. A hash-mismatched paused/queued
record is made unavailable instead of resumed, while the working bytes remain
unchanged; this also covers retained files sharing a directory or pathname with
another record.
`/delete` intentionally leaves file contents on disk; `/purge` (`surge rm
--purge`) fails closed without removing the record or files because a separate
explicit file-deletion operation is not implemented by this change and no
pathname or ownership check is claimed to prove object identity.

### Conditional record-only retirement (patched managed daemon)

Each record inserted into the patched daemon's durable master list receives a
daemon-generated opaque incarnation token that is never accepted from clients
and survives daemon restart. Authoritative `/list` row snapshots include that
immutable binding only for a currently supported, unique, non-retiring record;
the binding is derived from the same atomic persisted-record snapshot used to
render the row (legacy, malformed, duplicate, pending, or retired rows omit it).
The authenticated `POST /download/retire?id=<id>` route with body
`{"incarnation":"<token>"}` validates the captured binding under the same
per-record authority that guards admission, retirement, and ID reuse, durably
records the pending retirement decision, and rechecks the binding under the
store lock immediately before deleting only record/detail metadata; it never
refetches a fresh token to reinterpret an old selection. The compatibility
read-only route `GET /download/incarnation?id=<id>` remains available, but the
desktop app relays the token captured from the rendered snapshot through
selection/confirmation and does not call that lookup before retirement. Legacy
records without a binding, same-ID replacements, missing/stale records,
pending/retired records, invalid tokens, unsupported services/routes, and
unsupported/older daemons fail closed without retargeting or metadata/payload
mutation. The existing ID-only `/delete` route and Pause/Resume routes remain
present for compatibility; the desktop app never falls back to `/delete` or
`/purge`, and the old tokenless remove action is not reachable. Completed final
files, partial `.surge` files, and replacement backups are preserved. A pending
or unconfirmed retirement is reported as such because it may settle later or
after a restart; no command retries it automatically. Startup recovery of a
conditional pending marker requires a validated matching incarnation before
deleting any detail/master metadata; mismatch/corrupt/unsupported markers fail
closed and preserve the current record and files, while legacy unconditional
pending markers keep their prior behavior. These are process-local/store
cooperative fences for cooperating patched daemons only: older binaries, direct
state writers, and arbitrary filesystem writers are not excluded.

Category-move metadata writes that may have renamed before failing directory sync preserve
both source and copied target files and report an unconfirmed failure instead of
deleting the possibly referenced target.
New non-replacement downloads publish with fail-if-exists/no-replace semantics
rather than silently overwriting an existing destination; the approved
replacement path keeps its backup-and-no-replace publication. This is
in-process cooperating-daemon coordination only: the state lock remains
advisory, and older binaries, direct state-file writers, external filesystem
writers, path alias races, and uncooperative writers recreating or replacing
paths remain out of scope and are not prevented. Multi-select UI removal remains
disabled and unchanged.

## Replacement backup recovery (local admin only)

An explicitly authorized replacement keeps the original destination as a
sibling backup. Before any file is moved, the daemon creates two independent
pieces of metadata:

- a no-overwrite crash marker in the destination directory
  (`.surge-recovery-<digest>`). Its name reveals only the marker suffix and its
  presence in that directory; its content contains only a format version and
  creation time.
- a separate create-only recovery record in the daemon's local state database
  under the normal state directory. It contains the job ID, the **original**
  destination, the working path, the retained candidate path, the marker path,
  and its creation time. It contains no request headers, URLs, or tokens.

The state record is committed and then read back through the production store
path before the original is moved. It has an explicit independent lifecycle:
cancel, normal job removal, completed/failed cleanup, and success never delete
it, and a category move or `DestPath` update never rewrites the stored original
destination. A lookup therefore remains anchored to the original
destination/candidate even after the download row is gone or has moved. The
record is not an authorization token and grants nothing by itself. Its
confidentiality is the same as existing download paths: it lives under the
daemon state directory as an owner-only (`0600`) file on Unix. On Windows,
inherited permissions are not verified and no ACL confidentiality is claimed;
the state record relies on the same local-data boundary as other download
state, while the crash marker additionally minimizes its own content.

The original is not moved until the daemon has (a) written the marker, (b)
verified the exact number of bytes written, (c) synced and closed it, (d)
reopened it through the same production read/validation path, (e) committed the
independent durable mapping, and (f) read that mapping back and confirmed it
matches exactly. A pre-existing marker, candidate, or durable mapping, a short
write, sync/close failure, a restrictive umask that leaves the marker mode
`000`, an oversized or escaped path, a marker that fails reopen validation, or
a mapping that cannot be committed/read back all fail closed **before any
move**, leaving the original destination and the completed working file in
place. The second pre-move marker reopen compares the exact marker that was
created, not merely any valid marker. On any error the daemon does **not**
delete the marker or the mapping, even when it can no longer prove it created
the marker: another process may already have substituted that path. A partial,
unsynced, mode-`000`, or otherwise invalid marker is therefore retained for
explicit inspection and may make a later attempt fail closed instead of
silently retrying or overwriting. A valid mapping and marker remain inspectable
after an ambiguous read-back failure, but the mapping is never authorization
and no automatic retry is attempted. After a successful move, cancellation,
normal removal, or process crash the marker and the durable mapping are
retained. They are never restored automatically and never used to overwrite or
delete user data.

A post-backup publish failure is reported with a generic recovery-needed
status; raw paths, URLs, headers, and tokens are not added to public events or
logs. Recovery is a **process-crash** aid, not a power-loss guarantee, and it
does not claim race freedom against arbitrary external writers.

### Supported user-facing lookup

The supported recovery path is the authenticated, read-only daemon route:

```
GET /collision-recovery?id=<job ID>
Authorization: Bearer <daemon token>
```

It returns a fixed availability status, **observable existence booleans**
(`manifest_present`, `destination_present`, `working_present`,
`candidate_present`), and file **basenames** only. It reads the durable
create-only mapping by job ID, so it still works after the download record has
been cancelled/removed or its destination has been changed by a category move.
It never returns absolute paths, the job ID, or the replacement marker;
basenames are the only path-derived fields. It never infers a phase or history
from which files happen to exist, and never modifies, restores, or deletes
anything.

On Unix the marker and the durable mapping are opened with no-follow,
non-blocking primitives, so a path substituted with a FIFO at the pre-open seam
cannot block the read; the opened descriptor must still be a regular file. The
pinned regressions create a valid regular marker/mapping and swap it at that
seam (the equivalent pre-open seam on Unix, where no `Lstat` precedes the safe
open; after the regular-file `Lstat` and before `os.Open` on Windows), then
assert a bounded rejection with the substituted path retained. The Unix
regressions use a FIFO; Windows exercises the same marker seam with a directory
and skips FIFO construction, and has no mapping substitution case. A separate
mapping case opens a FIFO substituted before any validation; that is a
pre-existing-FIFO rejection check, not evidence about the former
`Lstat`-to-open window. This bounds only that specific seam and does not claim
race freedom against arbitrary external writers. Windows keeps its existing
pre-open symlink/non-regular rejection plus the same-file check.

The route is available in the patched bundled daemon. For a manual local check,
run the staged patched binary as a normal loopback server and use its token:

```sh
# Linux: from the directory containing the staged patched binary
./surge-x86_64-unknown-linux-gnu server --port 1700
./surge-x86_64-unknown-linux-gnu token   # prints the bearer token
curl -fsS -H "Authorization: Bearer <token>" \
  "http://127.0.0.1:1700/collision-recovery?id=<job ID>"
```

```powershell
# Windows PowerShell
.\surge-x86_64-pc-windows-msvc.exe server --port 1700
.\surge-x86_64-pc-windows-msvc.exe token
Invoke-RestMethod -Uri "http://127.0.0.1:1700/collision-recovery?id=<job ID>" `
  -Headers @{ Authorization = "Bearer <token>" }
```

`orchestrator.LookupReplacementRecoveryAt` is an internal Go library API for
embedders that already hold an exact destination and persisted marker. When a
durable mapping exists it wins, so the lookup stays anchored to the original
destination/candidate. It is **not** a standalone command or CLI and is not
required for normal recovery. There is no frontend or automatic recovery UI.

## Advanced: Running the daemon (Windows)

Surge runs as a separate server process. Download `surge.exe` for Windows from the
[Surge v0.13.1 release](https://github.com/SurgeDM/Surge/releases/tag/v0.13.1),
then extract it to a folder.

A minimal local setup uses two PowerShell windows, both opened in that extracted
Surge directory. In the first window, start the server and leave it running:

```powershell
.\surge.exe server --port 1700
```

Then open a second PowerShell window in the same extracted Surge directory and
print a user token:

```powershell
.\surge.exe token
```

(If you separately configure a Windows service, `.\surge.exe service token` prints
the service token instead; installing a service is not required for this setup.)

Then in the app:

- URL: `http://127.0.0.1:1700`
- Token: paste the token printed by `.\surge.exe token`. Enter it **raw, without a
  `Bearer ` prefix** — the app adds the `Authorization: Bearer` header itself. A
  Surge service token works in the same field if you use one instead of a user
  token.

### Network exposure

Upstream Surge v0.13.1 still defaults its server to all interfaces
(`0.0.0.0`), not loopback-only. Set `network.bind_host = '127.0.0.1'` in the
Surge settings before starting a manually installed daemon. If you do not, block
inbound port 1700 in Windows Firewall (or your equivalent), or put the daemon
behind an HTTPS tunnel. The app requires HTTPS for anything that is not loopback
HTTP, but that is a client-side rule only; it does not restrict who can reach
the daemon.

## Advanced: Running the daemon (Linux)

The same Surge release ships Linux binaries. Download
`Surge_0.13.1_linux_amd64.tar.gz` (or `Surge_0.13.1_linux_arm64.tar.gz`) from the
[Surge v0.13.1 release](https://github.com/SurgeDM/Surge/releases/tag/v0.13.1),
then extract it to a folder.

A minimal local setup uses two terminals, both opened in that extracted Surge
directory. In the first terminal, start the server and leave it running:

```sh
./surge server --port 1700
```

Then open a second terminal in the same extracted Surge directory and print a
user token:

```sh
./surge token
```

Then in the app:

- URL: `http://127.0.0.1:1700`
- Token: paste the token printed by `./surge token`. Enter it **raw, without a
  `Bearer ` prefix** — the app adds the `Authorization: *** header itself.

The port-1700 exposure caveat from [Network exposure](#network-exposure) applies
on Linux too: firewall the port (e.g. `ufw deny 1700/tcp`) or tunnel the
connection before starting a broadly-listening server.

## What the GUI does

- **Connect / list**: authenticated `GET /list`, then the queue refreshes on a
  timer.
- **Live progress (optional)**: authenticated `GET /events` SSE adds
  near-real-time progress on top of polling. The snapshot cursor is captured
  before `/list` and every event is sequenced at client receipt, but receipt
  order cannot prove daemon order: the daemon stream carries no generation id,
  so the cursor is a conservative heuristic, not absolute ordering. Byte
  counters are kept monotonic for a download generation as a best-effort
  guard; a transient stale value can still appear. A
  snapshot that reports fewer bytes than the displayed value for the same
  id/addedAt is ambiguous: if a newer progress receipt arrived after the list
  request started, the live value is kept and a fresh authoritative follow-up
  read (single-flight, bounded backoff) conservatively confirms whether it was a real reset.
  Only a read that still reports the lower value after its cursor covers the
  newer receipt is treated as a likely reset; live events for that row are then
  quarantined because a delayed sample from the previous generation cannot be
  distinguished without a daemon generation id. Snapshots alone update the row
  until its `addedAt` changes, the record disappears, or it becomes
  `completed`/`failed` (paused/pausing do not release the quarantine). A lower snapshot with no
  newer in-flight progress is accepted as a reset through reconciliation, without
  claiming that a stale snapshot can never overwrite newer progress.
  The `/events` handshake is bounded but an established idle body is never cut,
  manual mode disables proxies, and repeated malformed or immediately-empty
  streams back off and fall back to polling. Reconnect backoff resets only after
  a sustained stream, so one valid frame followed by an immediate EOF keeps
  backing off instead of retrying forever at 500 ms. Listener registration is
  bounded, cleaned up on failure/timeout, and retried on the next reconnect; the
  native stream starts only after all three listeners are ready.
- **Add URLs**: accepts HTTP(S) URLs one per line. Blank lines are ignored;
  invalid or non-HTTP(S) lines are reported without being sent; up to 100 lines
  are attempted per batch. Valid lines are submitted strictly one at a time
  through the existing single-add route, so the daemon still manages download
  concurrency itself. Each line reports exactly one outcome: accepted/queued,
  pending approval, duplicate, invalid, failed, or unconfirmed (ambiguous).
  A disconnect, a definitive connection failure, or an unconfirmed request
  stops the batch; remaining links are not attempted, and
  invalid/failed/unconfirmed/unattempted lines stay in the input for the user
  to fix or resend deliberately. Nothing is retried automatically. Pending approval still happens in the Surge TUI on the daemon
  host; a duplicate URL is reported and not re-queued.
- **Pause / resume**: sends `/pause` and `/resume` for the selected record.
- **Pause all / Resume all**: sends the daemon's bulk `/pause-all` and
  `/resume-all` routes. These apply to the daemon's whole queue, not just the
  rows currently filtered in the UI. Pause all targets every item except
  completed, already-paused, and errored ones (queued and unknown included);
  Resume all targets every paused item, including individually paused ones.
  The UI reports accepted and failed counts from the bounded, validated
  per-item response. Per-item daemon error text is never forwarded: it can
  contain a token, URL, or local path, so failed rows show a fixed safe
  message and only the validated item id. The UI acknowledges the request,
  states that row changes are applied asynchronously, and keeps refreshing
  periodically. A transport or malformed/unconfirmed outcome is reported as
  uncertain, triggers a fresh daemon reconciliation, and is **never retried
  automatically**. If the connection changes while a bulk request is in
  flight, a persistent warning survives reconnect and clears only on explicit
  per-warning dismissal. It says the current connection **may be the same
  daemon**, so the unconfirmed action may still apply; it never claims the new
  connection is unaffected. A timeout on the connection that is still current
  says so directly instead of blaming a previous connection. Warnings stay
  visible while offline/connecting, are bounded in number, and any overflow is
  reported conservatively; the overflow summary has its own dismissal that
  leaves the individual warnings in place. A busy/rejected bulk attempt never
  turns a still-confirmed request into an uncertainty warning. Server ids and
  raw per-item error strings are never rendered.
- **Remove**: asks for confirmation bound to the selected row's captured
  ID+incarnation snapshot identity, then sends one distinct conditional record
  retirement request through the snapshot's connection epoch. It never fetches
  a fresh token, retargets a replacement row, uses the legacy ID-only `/delete`
  route as a fallback, or calls `/purge`. Unsupported/older daemons, rows with
  no snapshot identity (legacy/unknown), changed connections, replaced rows,
  and invalid tokens fail closed without metadata or file changes. Record
  removal deletes only the queue record and resume metadata; completed final
  files, partial working files, and backup files remain on disk. A pending or
  unconfirmed outcome is reported honestly without claiming the queue was
  refreshed, because retirement may settle later or after a daemon restart and
  is not retried automatically.
- **Disconnect**: stops the bundled managed daemon and clears the connection. An externally managed daemon is not stopped.
- **Open download location**: offered on completed rows. Sends only the row id;
  the backend refreshes `/list` on the owned bundled daemon, requires exactly one
  completed, non-moving, present file, validates the reported destination
  (unsupported, non-local, or unsafe locations fail closed), then opens the
  containing folder in the platform file manager. Manual/external connections are
  refused; the destination path is not returned to the app interface or logged by the app.
- **Global download speed limit**: reads `network.global_rate_limit` from
  `/settings` and saves a decimal MB/s value (`0` = unlimited) through
  `/rate-limit/global`, confirming the readback. Only the bundled managed daemon
  can be written; an unconfirmed write disables speed control until the app
  restarts.
- **Daemon max simultaneous downloads**: reads
  `network.max_concurrent_downloads` from `/settings` (1–10; default 3) and
  saves it with `PATCH /settings` using the change's `before` baseline. Only the
  bundled managed daemon can be written; manual connections are read-only. The
  app never restarts the daemon, so the UI presents every save as requiring a
  daemon restart and does not claim the running concurrency changed. A 409
  means the daemon value changed since it was loaded; reload and retry. An
  unconfirmed write disables this control until the app restarts, independent of
  the speed-limit control.
- **Default download folder**: reads `general.default_download_dir` from
  `/settings` (empty means the daemon's current directory) and saves it with
  `PATCH /settings` using the change's `before` baseline. Only the bundled
  managed daemon can be written; manual connections are read-only and the
  folder picker is disabled there (a remote daemon's filesystem is not this
  machine's). The daemon validates existence on its own filesystem, needs no
  restart, and already-queued downloads keep their add-time destination. A 409
  means the folder changed since it was loaded; reload and retry. An
  unconfirmed write disables settings writes until the app restarts.
  **Browse…** opens the native folder picker
  (`@tauri-apps/plugin-dialog` / `tauri-plugin-dialog`,
  `dialog:allow-open`; no shell) on managed local connections only.
  Cancelling leaves the draft untouched; a pick only fills the typed field and
  still requires **Save folder**. Typing or pasting the daemon-side path
  remains as a fallback. Path validation is bounded length + NUL rejection
  only; existence is judged by the daemon. Bridge errors never echo the path.

## Automatic MD5 + SHA-256 (managed daemon only)

The batch submission form has one optional hash checkbox. Its initial state is
the persisted app-wide default, which is `false` until the user changes it. The
default affects future batches only; it does not retroactively hash existing
rows. Per-batch choices are otherwise independent.

The backend binds hashing to the **confirmed queued download id**, not to a URL,
filename, or queue difference. It also persists a random per-owned-queue
namespace anchored to the authenticated app-private managed state directory,
plus the daemon-reported `added_at` (zero when v0.13 omits it) and a stable
queue fingerprint read back from that daemon. The namespace deliberately does
not depend on the ephemeral
connection id or process id, so the exact same persistent managed queue resumes
after an app restart. A `202 pending_approval` response carries an
approval-request id rather than a download id, and a duplicate has no new id, so
neither is bound. An ambiguous add is never retried automatically. If the association or provenance
cannot be proven, the intent is not recorded and `hashRecorded` is false instead
of guessing another download with the same id. If the app crashes after the
daemon acknowledges the add but before the intent file write is durable, the add
can succeed without a hash intent; this is an unavoidable two-party
acknowledgement window, and the feature does not claim exactly-once processing.
The add response reports whether the intent was durably recorded.

Only the owned bundled managed daemon is eligible. Manual/remote connections
are never hashed. A single bounded background worker makes an authenticated
`GET /list` and requires exactly one row with the bound id. It hashes only when
the daemon record is `completed`, its phase is not `verifying` or `finalizing`,
and it is not `moving`, `file_missing`, or `processing`. If a post-download hook
applies to the download (using the same released v0.13.1 category selection as
the daemon), the hook must also have finished (`processed`). Completed rows that
are still finalizing remain waiting. The daemon-provided destination is never
accepted from the UI.

The file is opened read-only and never written. On Linux each component is
opened relative to the previous directory with `O_NOFOLLOW`; the final regular
file is pinned before it is read and every ancestor-directory identity is
recorded. After the read, the path is reopened component-by-component from the
root, descriptor-relative and no-follow, and each ancestor identity plus the
final file identity, size, mtime, and change time (`ctime`) must match. This
rejects a replaced
ancestor even when the original inode is hard-linked into the new path. The
mount is checked against the same conservative local-filesystem allowlist used
by the open-location feature.

On Windows the path must be a drive-letter path on a fixed local drive.
UNC, verbatim, device, drive-relative, alternate-stream, reserved-device, and
trailing-dot/space names are rejected before any file is opened. The drive root
is pinned, then each component is opened with `NtCreateFile` relative to the
previously opened directory handle using `FILE_OPEN_REPARSE_POINT`. Every
opened component is checked for reparse tags (symbolic links, junctions, mount
points, or any other reparse point), directory/file type, disk-backed (non-
network) file type, and offline/recall attributes; any uncertainty fails
closed. The final regular file is read from that same handle. After the read,
the handle identity, size, mtime, and NTFS change time are rechecked, then the
drive root and every component are reopened and compared with the originally
pinned identities. A replaced root, ancestor, or final file fails even if the original
file object remains reachable through the old handle.

Both digests are streamed in one pass over the same opened handle with a fixed
64 KiB buffer. The daemon record (same id, `added_at`, destination, size,
completion state, hook state), managed daemon ownership, and connection
epoch/pid are rechecked before publication, and the post-download hook
configuration is read again after hashing. A changed or replaced file, replaced
ancestor, duplicate id, unsafe path, stale intent generation, removed record,
changed daemon, or malformed hook settings fails closed without publishing
digests. When completed rows are served, the authoritative `/list` record, the
same completion/hook rules, and the exact persisted file identity (including
change time) are re-verified first; a removed/replaced file or removed/changed
queue record is invalidated to `stale` before any digest is returned. Rows that
completed or changed while that validation was paused are not published with
digests, and the `set_download_hash_intents` response goes through the same
verified serve path instead of returning stored values directly.

Only sanitized states (`pending`, `complete`, `failed`, `unavailable`, `stale`,
`disabled`), whole lowercase hex digests, and byte counts cross IPC. Raw paths,
URLs, tokens, daemon errors, category commands, and hook errors never do.
Results are associated with the stable per-owned-queue namespace, not an
ephemeral connection id or process id. A replaced/new managed queue, a different
namespace, a reused id with different provenance, or missing/malformed
namespace metadata fails closed as `stale`; it is never rebound by id alone. A
new app lifecycle for the exact same persistent managed queue resumes saved
pending work and retains completed digests only after a fresh `/list` record and
the exact file identity are revalidated. A separate in-process lifecycle fence
still prevents old in-flight work from publishing after disconnect/reconnect.

State is stored in a bounded, versioned JSON file in the app-private managed
state directory, alongside a separate random namespace file created with
private permissions. Writes use a same-directory temporary file, fsync, an
atomic rename, and a directory fsync on Linux. Publication uses a two-phase
durable marker: `pending` is synced before the rename, `durable` after the new
state and directory entry are synced, and `acked` only after the caller proves
the lifecycle still authorizes the write. An unacknowledged `pending` or
`durable` marker makes the next owner fail closed; a stale lifecycle aborts
before `acked`, so a successor never accepts obsolete authority. An `acked`
marker records an authorized durable state whose unlink was not durable, and a
successor may accept that state. Consequently a lost reply after authorization
can make an operation visible after restart even though the caller saw an
unconfirmed error; this is deliberately not an exactly-once promise. A pending
marker is never treated as confirmation, and no manual removal is required or
recommended. The namespace is independent of the persisted default preference,
so a missing/corrupt queue namespace cannot erase the user's default. Missing
state means disabled and empty. Malformed or unsupported-version state fails
safe to disabled/empty rather than guessing. Duplicate ids in one binding call
keep the last value, and the record count is bounded.

The advisory lock protects only owners that honor it. An older build or another
writer that ignores the lock can interleave with a cooperating owner; a
check-then-rename cannot close that window. Mixed old/new versions running at
the same time are not claimed to be safe. Directory durability is implemented
for Linux; the Windows path is compiled but not runtime-validated in this
environment; macOS and other platforms have no implemented directory-durability
primitive, so automatic hash persistence fails closed there before creating
namespace metadata. macOS is therefore intentionally unsupported for this
feature rather than silently assuming directory durability. The helper fallback
that re-executes the main binary is also not packaging-validated. A
non-filesystem global initialization guard is taken before the helper performs
any path lookup, so successor helper processes, including lexical or symlink
aliases of the same directory, fail closed instead of accumulating behind an
uninterruptible preparation wait. This guard is not keyed by the supplied path
and does not extend across different Linux users or network namespaces, or
across Windows logon sessions. The per-directory advisory lock still serializes
cooperating owners that share the directory. An operation already stuck in such
a kernel wait cannot be cancelled and can keep the guard until the kernel
returns.

Metadata checks cannot prove immutability against a same-user actor that
mutates a file during the read, replaces an ancestor after the final descriptor
check, or deliberately restores its size, mtime, and change time afterwards.
Including ctime catches ordinary same-size rewrites that restore only mtime, but
a privileged or same-user actor with the tools and timing to restore all
metadata cannot be fully excluded. These checks reduce the race window and reject
every detectable change, but they are not a cryptographic guarantee. On Linux the pinned handle is reopened through `/proc/self/fd`; if
procfs is unavailable the hash fails closed. On Windows the pinned
`FILE_OPEN_REPARSE_POINT` component chain and the post-read re-walk narrow the
same race window; neither platform claims cryptographic immutability.

### IPC contract

- `add_download_with_options(url, hash)` → `{ status, id?, hashRecorded? }`.
  `id` and `hashRecorded` are present only for a confirmed queued add when
  `hash` was requested. `status` remains `queued`, `pendingApproval`, or
  `duplicate` for compatibility.
- `get_automatic_hash_settings()` → `{ defaultEnabled }`.
- `set_automatic_hash_default(enabled)` → `{ defaultEnabled }`.
- `set_download_hash_intents([{ id, enabled }])` → current sanitized rows,
  re-verified through the same serve path (never stored digests directly).
  Accepts only daemon ids and booleans; at most 100 intents per call.
- `get_download_hashes()` → current daemon's sanitized rows, re-verified
  against the authoritative queue record and exact file identity first.
- `refresh_download_hashes()` → asks the single worker for another pass and
  returns the re-verified currently visible rows.

### Where files land

Downloads are written on the **daemon host**, not the machine running the GUI. With
Surge's default settings that is usually the user's Downloads folder on the daemon
host, or wherever `--output`, config, or category settings point. The app can set
a default folder for the managed local daemon in Settings; manual remote
connections are read-only. Daemon/category settings may override defaults; treat
the daemon's own configuration as the source of truth.

## Windows build (manual only)

- Workflow: `.github/workflows/windows-build.yml`
- Trigger: manual only, via the GitHub web UI:
  **Actions → Windows build (manual) → Run workflow**. No push, pull-request,
  schedule, or release triggers, and no release, deploy, or signing steps.
- Runner: `windows-latest`, with `contents: read` permission; concurrent runs on the
  same ref cancel in progress.
- Steps: frontend check / test / build, then Rust `fmt --check` / `test` /
  `clippy --all-targets -- -D warnings`, then
  `npm run tauri build -- --bundles nsis`.
- Output: unsigned NSIS setup EXE uploaded as artifact
  `surgui-windows-x64-exe` from `src-tauri/target/release/bundle/nsis/*.exe`,
  retained **7 days** then auto-deleted by Actions. NSIS upgrade compatibility
  from a previous install under the old product name is not tested and not claimed.

## Linux build (manual only)

- Workflow: `.github/workflows/linux-build.yml`
- Trigger: manual only, via the GitHub web UI:
  **Actions → Linux build (manual) → Run workflow**. No push, pull-request,
  schedule, or release triggers, and no release, deploy, or signing steps.
- Runner: `ubuntu-latest`, with `contents: read` permission; concurrent runs on the
  same ref cancel in progress. The job installs the Tauri v2 Linux prerequisites
  (`libwebkit2gtk-4.1-dev` and friends) before building.
- Steps: frontend check / test / build, then Rust `fmt --check` / `test` /
  `clippy --all-targets -- -D warnings`, then
  `npm run tauri build -- --bundles deb,appimage`.
- Output: unsigned `.deb` uploaded as artifact `surgui-linux-x64-deb` from
  `src-tauri/target/release/bundle/deb/*.deb`, and an AppImage uploaded as
  `surgui-linux-x64-appimage` from
  `src-tauri/target/release/bundle/appimage/*.AppImage`, both retained
  **7 days** then auto-deleted by Actions.

## Install notes

- The setup EXE is **unsigned**. Windows SmartScreen may warn about an unrecognized
  app or unknown publisher; that is expected. Only install artifacts built from a
  trusted commit in this repository.
- On Linux, install the `.deb` with `sudo apt install ./surgui_*.deb` (or
  `dpkg -i` plus `apt -f install`), or run the AppImage directly after
  `chmod +x`. Both are **unsigned**; this is expected, the same as the Windows
  EXE. The AppImage needs a FUSE-capable environment (or run it with
  `--appimage-extract-and-run`).
- No GitHub Release is published automatically. Publication happens by hand, only
  after an EXE smoke test passes.
- MSI installations are not upgraded in place by the setup EXE. If Surgui
  (previously installed under the old product name) is currently installed,
  uninstall it first (Windows → Apps & features, or accept any NSIS installer
  prompt to remove it) before running the setup EXE. NSIS upgrade
  compatibility from a previous install under the old product name has not been tested
  and is not claimed. This only removes the GUI install, not files downloaded by
  the separate Surge daemon.

## Verification

- Frontend: `npm run check` (svelte-check), `npm test` (node --test on
  `src/lib/queue/*.test.ts`), `npm run build` (vite build).
- Rust, from `src-tauri/`: `cargo fmt --check`, `cargo test`,
  `cargo clippy --all-targets -- -D warnings`.
- Automatic-hash Rust tests cover known MD5/SHA-256 vectors, zero-byte and
  multi-buffer files, unsafe paths, same-size modification and replacement,
  the v0.13 completion/finalizing/hook matrix, duplicate and missing ids,
  stale intent generations, stable per-queue namespace/provenance binding,
  pending resume after restart, fail-closed serving after file/queue removal
  or replacement, the disabled app default with fail-closed atomic
  persistence (including pending/durable/acked markers, stale-lifecycle abort,
  lost-reply durability, marker-cleanup failure, durable restart recovery,
  pre-lock helper blocking, and reaper wakeup/spawn-failure paths), malformed
  hook settings, cancellation, and the single bounded worker. Windows-cfg filesystem tests cover a nested
  regular local path, nonlocal/device/verbatim and dangerous names,
  symbolic-link, junction/reparse, replaced-ancestor, mutation/replacement
  during hashing, cancellation, and identity/descriptor stability. The Windows
  link tests explicitly skip only when the test account lacks symlink/junction
  creation privilege.
- Pinned Surge attempt-lifecycle tests use the real scheduler and one actual
  lifecycle worker with deterministic barriers to cover repeat same-URL
  attempts with distinct IDs/files, active duplicate blocking, active cancel
  settlement and retry suppression, failed-delete retry with pending durable
  retirement, idempotent directory-sync replay after rename-then-sync failure,
  retired-shortcut repeated directory-sync failure then successful retry for
  both cancel and process removal, detail-only metadata removal, queued
  non-inflight cancel settlement, held retry EventQueued pause-to-cancel
  authority, terminal-aware queued/resumed event ordering across removal,
  deterministic fast-completion queued/resumed ordering, Pause-vs-Cancel and
  Pause-then-Resume publication barrier ordering with unrelated progress and
  teardown, exact observed pause-before-resume event sequence, queued/resumed
  publication failure and timeout propagation through real admission with queued
  failures returning the exact committed-but-not-scheduled error while retaining
  the committed admission state, queued record/header metadata, and byte-identical
  working reservation, resumed failures retaining paused bytes, no started task,
  and held queued-publication concurrent Resume/Cancel serialization with bounded
  teardown, explicit unconfirmed Pause
  and Resume failures for full/shut-down buses, resume versus removal
  serialization and stale resume after restart, pre-admission ID recheck, record
  removal retaining completed and incomplete/user files, startup integrity
  retaining an intentionally retained `.surge` file beside an active record and
  preserving shared-pathname retained bytes on a hash mismatch while retiring
  the mismatched record, category metadata rename-then-
  sync uncertainty preserving both byte-identical copies with successful-path
  coverage, disabled purge fail-closed behavior, rm help consistency, default
  finalization no-replace behavior, delayed retired-attempt events,
  newer-attempt artifact protection, caller-provided ID collisions, and legacy
  record reload. The build scripts verify exact
  single-`RUN`/`PASS`/no-`SKIP` selection for these attempt tests. Pinned Surge
  recovery tests cover marker retention for a short/partial write,
  sync failure, close failure, restrictive mode-`000` umask, reopen-validation
  failure, and a deterministic cleanup-point substitution (the substituted file
  must survive byte-identical). Mapping retention and inspectability are covered
  only when the orchestrator's `putReplacementRecovery`/`getReplacementRecovery`
  boundary returns a commit or read-back error, including no automatic retry and
  no ownership claim. Failures inside the store's own create-only mapping
  write/sync/close/stat/read-back are not injected, so those retention paths are
  implemented but untested. The bounded substitution regression swaps a valid
  regular marker or mapping at the pre-open seam and asserts a bounded,
  non-clobbering rejection: on Unix that seam is immediately before the
  no-follow, non-blocking open (there is no preceding `Lstat`), and Windows
  exercises the marker seam after its regular-file `Lstat` with a directory
  substitute while skipping FIFO construction. A separate mapping case only
  proves pre-existing-FIFO rejection, not the former `Lstat`-to-open window.
  Both build scripts register and zero-match-guard the same top-level test names.
- Admission-commit integration checkpoints (checkpoint-only, not shippable;
  no UI changes). The enqueue path records a durable intent via
  `BeginAdmission(cfg.ID)` under existing per-ID authority before any
  master/detail/header write and aborts before metadata or scheduler admission if
  intent storage fails. The enqueue path also calls `CommitAdmission(cfg.ID)`
  before publishing the queued event as DRAFT wiring; that enqueue commit wiring
  is unverified. On this new `BeginAdmission` failure path the pre-created
  `.surge` working reservation is deliberately left in place and is not
  unlinked: the path cannot prove that the object currently at that pathname is
  still the one it created, so it retains the artifact (or any substituted
  object at that pathname) for manual inspection and makes no claim that only
  owned bytes are affected or that the path is race-free. Admission intent
  failures are reported with sanitized errors that explicitly state the working
  reservation was retained,
  omit raw causes and state paths, and preserve `errors.Is`/outcome-unknown
  classification. A failed queued publication after that commit returns the
  exact committed-but-not-scheduled result and retains the committed admission
  state, queued record/header metadata, and byte-identical working reservation.
  A post-reservation second ID recheck that observes an unavailable ID retains
  the working path instead of unlinking by pathname (including any substituted
  object) and returns a sanitized error classified as `ErrIDExists` with an
  inspection notice; initial ID collision handling before reservation is
  unchanged. Admission directory-sync uncertainty preserves structured injected
  sentinel classification through `errors.Is` while the manager's public error
  string omits the sentinel and paths. Other existing enqueue/lifecycle failure
  paths (including record-build, replacement binding, and rejection cleanup)
  keep their prior pathname-based unlink behavior for now; those paths remain
  fail-closed limitations, are not proven object-identity safe, and are not
  changed by this slice. Deterministic enqueue subtests inject
  intent storage failure through the existing store directory-sync hook, prove
  the probe GET fired with exactly one baseline request and no subsequent GET or
  scheduler worker, check no master/detail row, unrelated records intact, and
  bytes preserved, and verify the working reservation and a substituted
  synthetic file at the reservation path are preserved without any unlink. A
  focused API test with bounded worker/server teardown exercises redaction
  through the real `/download` endpoint, asserts the sync hook was invoked once,
  the exact sanitized admission result is returned, and sentinel paths/causes
  are absent.   Enqueue `CommitAdmission` wiring is DRAFT only and unverified;
  the narrow `resumeOne` admission guard and the startup cleanup operation-wide
  admission deferral guard described below are wired, while restart cleanup
  enforcement, marker resurrection, public API status mapping, broader
  end-to-end coverage, and whole-protocol safety remain NOT wired and NOT
  verified in this slice.
  `types.DownloadRecord` carries a persistent, JSON-hidden `AdmissionManaged`
  provenance marker that defaults false on legacy gob records without the
  field and is set true only on the actual new Enqueue master record after
  `BeginAdmission` and before the first `AddToMasterListStrict`. For an
  existing same-ID record, a sparse `AddToMasterList` upsert copies provenance
  exactly from the persisted record (including after the category-move branch
  reloads the fresh master), so an incoming true cannot mark a legacy/unmarked
  record and an incoming false cannot clear a marked record; normalization,
  `SaveState` updates, and ordinary store updates preserve the marker. The
  `TestSurguiAttemptCommitUncertainPreservesState` regression also asserts the
  actual persisted target row carries `AdmissionManaged` true after the master
  write. The marker is DRAFT provenance used by the narrow resume guard and the
  startup cleanup deferral guard below; startup cleanup now defers instead of
  recovering or partially cleaning when admission state is unconfirmed, while
  restart cleanup enforcement, marker resurrection, public API mapping, and
  whole lifecycle safety remain NOT implemented or verified, and event-style
  upserts can still recreate a deleted marked record unmarked (an explicit open
  limitation not addressed by this checkpoint).
  Resume admission guard checkpoint (startup cleanup deferral is separate):
  `resumeOne` reads the strict master record and admission state under the
  existing per-ID authority before `ValidateResumeState`,
  `ExtractPausedConfig`, any resumed event, or scheduler admission. A record
  marked `AdmissionManaged` requires `committed` state with successful
  directory sync; marked missing whole registry, missing entry, intent,
  corrupt/unreadable registry, and sync uncertainty return one stable sanitized
  error that preserves `errors.Is` classifications and never exposes paths
  while retaining byte-identical master/detail/working metadata and starting no
  event or scheduler worker. Legacy unmarked records preserve
  empty-or-committed behavior, but intent and admission-registry errors fail
  closed for any ID. Explicit `Resume` and `ResumeBatch` share this guard and
  remain independent of `auto_resume`; automatic startup selection follows the
  admission-managed policy above (the guard is not conflated with
  `auto_resume`). Deterministic actual
  manager+store+scheduler tests cover marked committed success, marked
  intent/missing-whole-registry/missing-entry/corrupt/sync-failure rejection,
  unmarked missing and committed legacy success, unmarked intent/corrupt
  rejection, and batch rejection/success isolation with byte-identical
  rejection bytes, unrelated controls, synthetic state roots, and bounded
  worker/server cleanup. Startup cleanup safety is separate: both
  `NormalizeStaleDownloads` and `ValidateIntegrity` use strict nonmutating
  master reads and, under the same `masterMu`, check every row through a
  lock-held admission helper before path validation, metadata writes, or
  deletion. Any managed row without durably confirmed committed admission, any
  row intent, any registry read/decode/sync failure, or invalid/duplicate IDs
  defers the entire operation with a stable sanitized typed error preserving
  `errors.Is` causes and omitting paths, leaving mixed-store master, detail,
  and working-reservation bytes exactly unchanged. Legacy unmarked rows with no
  registry entry or durable committed state can continue; cleanup of unrelated
  legacy rows is intentionally delayed when any row blocks, so a deferred
  cleanup is not a completed recovery. Store regressions cover mixed
  legacy+managed intent/missing/corrupt/sync failures and committed/legacy
  controls, byte retention, strict unsupported-master non-deletion, invalid and
  duplicate IDs, and bounded no-deadlock; a real `cmd`
  `runStartupIntegrityCheck` integration covers a downloading managed row with
  a missing working file plus an unrelated legacy row. Marker resurrection,
  restart cleanup enforcement, and public API outcome mapping remain
  incomplete and unverified.
  Storage primitive tests cover durable begin/commit, injected pre-rename
  failure, post-rename directory-sync uncertainty and retry, strict
  admission-specific bounded frame validation with a SHA-256 integrity check
  (including lengthened-frame inner garbage, truncation, corrupted digest,
  trailing bytes, and unsupported or malformed records), exact
  maximum-encoded-size roundtrip, and oversized-write rejection that preserves
  existing bytes before any temporary file or rename. Legacy history/detail gob
  reading remains on the shared unchanged baseline. On Unix/Linux the
  symlink/special-path fail-closed tests assert real symlinks; on Windows
  creating test symlinks requires symlink privilege (Developer Mode or
  elevation), and if unavailable the test emits an explicit capability SKIP
  that both build no-skip gates reject as a failure instead of a silent pass.
  Non-symlink directory/special-path fail-closed assertions always run.
- Windows CI: the manual workflow above (`.github/workflows/windows-build.yml`)
  runs those same frontend and Rust checks on `windows-latest` and then builds
  the NSIS setup EXE, uploaded as a 7-day artifact. A green run covers checks
  and packaging only — it never installs or launches the app.
- Linux CI: the manual workflow above (`.github/workflows/linux-build.yml`)
  runs those same frontend and Rust checks on `ubuntu-latest` and then builds
  the `.deb` and AppImage, uploaded as 7-day artifacts. Same caveat: a green
  run covers checks and packaging only — it never installs or launches the app.
- The installed GUI is a separate manual smoke, done before any publication:
  install a fresh EXE (or `.deb`/AppImage on Linux) and exercise connect, add,
  pause, resume, remove, and disconnect against a real daemon.

## Development

On Linux, the Rust side needs the Tauri v2 system prerequisites before
`cargo`/`tauri dev` will build, e.g. on Debian/Ubuntu:
`sudo apt install libwebkit2gtk-4.1-dev build-essential curl wget file libxdo-dev libssl-dev libayatana-appindicator3-dev librsvg2-dev`.

```sh
npm ci
npm run check     # svelte-check
npm test          # node --test on src/lib/queue/*.test.ts
npm run build     # vite build
```

Rust, from `src-tauri/`:

```sh
cargo fmt --check
cargo test
cargo clippy --all-targets -- -D warnings
```

No signing secrets, Surge tokens, or daemon setup are part of this repo or its CI.

## License

MIT — see [LICENSE](LICENSE).
