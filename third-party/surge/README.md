# Pinned Surge source build (groundwork only)

This directory pins the Surge daemon source that the Tauri app bundles. It
covers **source fetch + verify + patch + compile + bundle** only. There is
no runtime lifecycle here: no GUI code, no managed process, no runtime
download.

## Pin

- Upstream: `https://github.com/SurgeDM/Surge`
- Pinned tag: contents of `SURGE_VERSION` (`v0.13.1`)
- Tag commit (audit reference): contents of `SURGE_COMMIT`
  (`5310d31571147e034d2af3d0be6aea7cd2935064`)
- Source archive (CI fetches this exact URL, never `git clone`):
  `https://codeload.github.com/SurgeDM/Surge/tar.gz/refs/tags/v0.13.1`
- Archive SHA-256 (contents of `SURGE_SHA256`):
  `94e7dba82edd832bdcf3811ccf9d78a4c8f6fdb1a600f96bf2598d70c1bb348e`

The codeload tarball carries no git metadata, so CI cannot re-derive the
commit hash from the archive. CI pins the **content hash** above instead,
which is stronger for reproducibility: any tag move or content change fails
the `sha256sum -c` / `Get-FileHash` gate. The commit hash is kept here for
human audit.

## Patch

`surge-bind-loopback.patch` touches `cmd/root_http_server.go`,
`cmd/cmd_test.go`, and `internal/config/settings.go`:

- It adds a managed mode that binds `127.0.0.1` at the caller-supplied fixed
  port with no fallback, authenticates via an ephemeral in-memory token, and
  uses in-memory TLS PEM, plus managed-mode security tests.
- v0.13.0 made the standard server bind address configurable and defaults it
  to `0.0.0.0`. The patch changes `DefaultBindHost` to `127.0.0.1` and makes
  `validateBindHost` reject every non-loopback value, so neither the default
  nor a settings edit can expose the bundled daemon beyond the local host.
  Regression tests cover the loopback default, rejection of `0.0.0.0` and
  private addresses in the shared startup path before any listener exists,
  and the listener's actual bound address.

`surge-state-lock.patch` adds `cmd/state_store_lock.go`,
`cmd/state_store_lock_unix.go`, `cmd/state_store_lock_windows.go`,
`cmd/state_ownership.go`, `cmd/restart_handoff_unix.go`, and
`cmd/restart_handoff_windows.go`, and wires ownership/restart retry marker into
`cmd/root.go`, `cmd/server.go`, `cmd/root_http_server.go` (managed server),
and `cmd/fetch_session.go`:

- It adds a stable lock file (`.surge-state.lock`) inside the actual
  canonical state data directory resolved from the configured state path.
  The lock is acquired before `store.Configure`, startup normalization,
  integrity/file cleanup, or worker/server startup on the local daemon entry
  paths (root TUI, `server start` including managed service, managed server,
  and each foreground fetch store). The existing runtime-directory instance
  lock is preserved separately.
- The acquisition path creates only the configured state directory path and
  its own lock file (plus the existing separate runtime instance-lock
  directory/file created by the runtime lock); it does not mutate store bytes
  or config files, and startup is not claimed to be entirely mutation-free.
  The destructive `--reset-settings` config reset runs only after the held
  state lock is owned, including when config and state share a directory on
  Windows. Rejected contenders inspect existing store data without modifying
  it.
- The state lock is a separate OS-level advisory file lock. Daemon roots
  (`root`, `server start`, and managed server) keep the actual lock handle
  pinned until process exit and never explicitly release it after
  `srv.Close`/`store.CloseDB`; shutdown does not join every HTTP
  category-move path, so the OS closes the handle only when the process
  exits. Foreground fetch sessions acquire the lock for their isolated store
  directory and likewise retain it until process exit (fail closed rather
  than releasing while any worker/hook writer may still be active); only
  after the manager and event worker join and the session store is restored
  is the separate runtime session lock released. Process death releases the
  OS lock through normal handle closure. The lock file is never unlinked,
  truncated, or replaced, including on failure.
- Windows self-restart no longer passes a process handle or PID. It marks its
  explicit child with a single environment flag
  (`SURGUI_RESTART_STATE_LOCK_RETRY=1`) that only requests bounded retries of
  the actual exclusive OS state-lock acquisition. The old process keeps its
  lock pinned until exit, so the child can acquire only after that release;
  retries occur only on explicit lock contention (`ErrStateStoreInUse`) with a
  fixed bounded timeout/poll interval, and every other failure fails closed
  immediately. The flag is not proof of process exit and cannot bypass the
  lock; any launched process may request bounded retries, normal non-restart
  startup does not retry, and no store/config bytes are touched until the OS
  lock is genuinely acquired. Unix restart keeps the existing exec behavior.
  Actual full Windows TUI restart is UNVERIFIED (the bounded retry logic is
  covered by in-process tests; no full TUI restart is observed in CI).
  `--reset-settings` with a remote host target returns an explicit error
  instead of silently skipping the local reset; local reset still runs only
  after runtime and state locks are owned.
- Canonical path failures, unsupported locking, non-regular/symlinked/reparse
  lock paths, existing symlinked/reparse state subdirectories (such as
  `details`), symlinked/reparse master or detail entries, and ambiguous
  hardlink aliases (`nlink > 1` / `NumberOfLinks > 1`) for the lock file or
  existing store details fail closed with sanitized user-facing errors on
  both Unix and Windows. A state-directory alias that resolves to the same
  canonical directory shares the same lock.
- Scope is expressly **advisory and cooperating patched Surge daemons only**.
  Older Surge binaries, direct state-file writers, and arbitrary hostile
  filesystem writers are not fenced by this lock. It does not add a
  Pause/Remove endpoint or UI/routes and does not claim whole-queue safety.

`surge-attempt-lifecycle.patch` also adds daemon-owned conditional record-only
retirement. Each newly inserted master record receives an opaque
daemon-generated incarnation token (never accepted from clients, and persisted
in the master gob across restart); legacy rows have none. Authoritative `/list`
row snapshots emit that immutable binding only for a currently supported,
unique, non-retiring record from the same atomic persisted-record snapshot used
to render the row; legacy/malformed/duplicate/retiring rows omit it. The
distinct `POST /download/retire?id=<id>` (`{"incarnation":"..."}`) atomically
validates the captured binding under the same per-record authority used for
admission, retirement, and ID reuse, durably records a pending decision bound
to that incarnation, and revalidates the record under `masterMu` before
deleting only record/detail metadata. The compatibility read-only
`GET /download/incarnation?id=<id>` route remains, but clients relay the token
captured from the rendered snapshot instead of refetching before retirement.
Stale/replaced/missing/legacy identities, pending or retired states, invalid
tokens, and unsupported services fail closed without metadata or payload
mutation. Startup recovery of conditional pending markers requires the matching
validated incarnation before deleting any detail/master metadata; mismatch,
corrupt/unsupported identity, or unverifiable orphan detail fails closed while
legacy unconditional pending markers retain compatibility and already-absent
master metadata is handled durably. Completed final files, partial `.surge`
files, and backup files are preserved; `/delete` and Pause remain unchanged,
and `/purge` remains disabled. Pending/unknown retirement is reported honestly
because it may settle later or survive through restart; no automatic retry is
performed. Cooperative patched daemons are fenced; older binaries, direct
writers, and external filesystem writers are not. Handler, service, store, and
lifecycle TOCTOU tests use disposable fixtures, explicit barriers, and
persistence/restart checks, and are registered in both Linux and Windows build
gates.

`surge-attempt-lifecycle.patch` is applied strictly after the state-lock patch.
It adds common per-attempt authority across enqueue, resume/batch, cancel, and
removal (without changing the UUID format or `?id=` response contract for fresh
IDs), pre-admission ID rechecks against the scheduler, persisted store, and a
durable pending/retired attempt identity registry that survives restart and
fails closed when unavailable. Cancellation keeps retiring authority from
before scheduler slot removal through post-outcome settlement (including an
in-flight queued retry announcement), suppresses retries and late error
persistence for canceled workers, and removal requires full scheduler
settlement. Cancel returns success only after the lifecycle worker confirms
durable retirement; event publication is not persistence, and a nil/stopped
bus, publish failure, unsettled worker, or failed delete returns an explicit
unconfirmed error instead of reporting terminal removal. The master list is
validated with a strict non-destructive parser before metadata deletion:
unsupported/corrupt versions fail closed before any mutation, preserve
history/detail bytes, and are rejected by admission instead of treated as empty.
Pending retirement is durable across delete failure and retryable, and owner
startup re-replays pending tombstones idempotently (including missing records)
only upgrading to retired after durable metadata deletion, failing closed on
read/write/durability errors. Parent-directory sync is attempted where
supported and reported as uncertain/fail-closed where it cannot be guaranteed;
this is a process-crash aid, not a power-loss ordering claim. Delayed events for
pending/retired IDs are ignored. EventRemoved requires the per-attempt token of
a registered pending removal request; external/stale/legacy removal events are
ignored fail-closed across restart, and arbitrary old clients are not treated
as generation-authorized. Record removal deletes only persisted record/detail
metadata and never unlinks completed final files or incomplete/user files; the
explicit purge/file-delete path fails closed without removing the record or
files. Parent-directory sync is re-established on idempotent retries,
already-absent metadata paths, and retired-shortcut success paths; a visible
retired marker whose directory sync previously failed still fails closed and
remains retryable for both cancel and process-removal shortcuts. Any uncertainty
(including unsupported directory flush behavior on Windows) is reported
fail-closed without a power-loss ordering guarantee. Startup integrity never
deletes `.surge` files or infers ownership from pathname, including retained
files beside another record in the same directory and hash mismatches for a
shared pathname; a mismatched paused/queued record becomes unavailable instead
of resuming while the working bytes stay unchanged.
Category-move metadata writes that may have renamed before directory-sync
failure preserve both source and target bytes and report unconfirmed failure
instead of deleting a possibly referenced copy. Queue and resume announcements
publish from a non-lock-holding scheduler pre-start reservation under the
per-attempt publication authority before the task is runnable, with a bounded
ingress wait. Queued enqueue durably commits admission before publishing the
queued event; a failed queued publication returns an explicit sanitized
committed-but-not-scheduled error, removes the scheduler reservation without
starting the task, and retains the committed admission state, persisted queued
record/header metadata, and byte-identical working reservation (no rollback or
restart/resume enforcement is claimed for that committed row). Failed resumed
publication propagates through admission: the task never starts and the paused
record and working bytes are retained. Resume validates persisted detail before admission: unreadable,
permission/I/O, corrupt, empty, or misidentified detail fails closed; missing
detail is accepted only for a strict master record with no recorded hash or
progress and no existing working file, while any existing working file without
readable detail/hash is rejected with its bytes retained. Resume waits boundedly without holding the lock for
an in-flight pause announcement and fails explicitly when pause publication is
still pending past the bound or previously failed; Pause returns an explicit
unconfirmed event error on failed publication and keeps resume unconfirmed until
a later pause publication succeeds. Cancellation and pause share that authority
so queued/resumed events are not observed after completion and EventPaused is
observed before EventResumed or EventRemoved, without blocking unrelated
progress or teardown. New non-replacement
downloads use no-replace finalization instead of silently overwriting a
competing destination; approved replacement keeps backup/no-replace publication. It is in-process/cooperating-daemon coordination only:
the state lock remains advisory, no pathname check proves object identity, and
older binaries, direct file writers, path aliases, and external filesystem
writers remain out of scope and are disclosed in the top-level README.

The same patch adds an `internal/store` admission-commit storage primitive and
the enqueue integration checkpoints (no UI changes). Enqueue records a durable
admission intent under existing per-ID authority before any master, queued
detail, or header persistence and aborts before metadata or scheduler admission
if intent storage fails. The enqueue path also calls `CommitAdmission` before
publishing the queued event as DRAFT wiring; that enqueue commit wiring is
unverified. On this new
`BeginAdmission` failure path the pre-created `.surge` working reservation is
deliberately left in place and is not unlinked because the pathname cannot be
proven to still refer to the object created; the retained artifact (including
any substituted object at that pathname) is disclosed for manual inspection, and
no claim is made that only owned bytes are affected or that the path is
race-free. Admission
intent failures return sanitized errors that omit raw causes and state paths,
preserve `errors.Is`/outcome-unknown classification, and explicitly state the
working reservation was retained. A failed queued publication after that commit
returns the exact committed-but-not-scheduled result and retains the committed
admission state, queued record/header metadata, and byte-identical working
reservation. A post-reservation second ID recheck that observes an unavailable
ID retains the working path instead of unlinking by pathname (including any
substituted object) and returns a sanitized error classified as `ErrIDExists`
with an inspection notice; initial ID collision handling before reservation is
unchanged. Admission directory-sync uncertainty preserves structured injected
sentinel classification through `errors.Is` while the manager's public error
string omits the sentinel and paths. Other existing enqueue/lifecycle cleanup
paths (record-build, replacement binding, and rejection cleanup) retain their
prior pathname-based unlink behavior for now and remain fail-closed limitations
rather than object-identity proofs. Its focused
API redaction test uses a dedicated fixture with bounded worker/server teardown
and does not restore global hooks while goroutines may still be live.
Enqueue `CommitAdmission` wiring is DRAFT only and unverified; the narrow
`resumeOne` admission guard and the startup cleanup deferral guard described
below are wired, while restart cleanup enforcement, marker resurrection,
public API status mapping, broader end-to-end coverage, and whole-protocol
safety remain NOT wired and NOT verified in this slice.
`DownloadRecord` also
carries a persistent, JSON-hidden `AdmissionManaged` provenance marker that
defaults false when decoding legacy gob records and is set true only on the new
queued master record written by Enqueue after `BeginAdmission` and before the
first `AddToMasterListStrict`. For an existing same-ID record, a sparse
`AddToMasterList` upsert copies provenance exactly from the persisted record
(including after the category-move branch reloads the fresh master), so an
incoming true cannot mark a legacy/unmarked record and an incoming false cannot
clear a marked record; normalization, `SaveState` updates, and ordinary store
updates preserve the marker. The `TestSurguiAttemptCommitUncertainPreservesState`
regression also asserts the actual persisted target row carries
`AdmissionManaged` true after the master write. This marker is DRAFT
provenance used by the narrow resume guard and the startup cleanup deferral
guard below; startup cleanup now defers instead of recovering or partially
cleaning when admission state is unconfirmed, while restart cleanup
enforcement, marker resurrection, public API mapping, and whole lifecycle
safety remain NOT implemented or verified. Event-style upserts can still
recreate a previously deleted marked record without the marker; that
resurrection limitation remains open and is not redesigned by this checkpoint.
The narrow resume admission guard runs in `resumeOne` under the existing
per-ID authority before `ValidateResumeState`, `ExtractPausedConfig`, any
resumed event, or scheduler admission. It reads the strict master record and
admission state; a record marked `AdmissionManaged` requires `committed` state
with successful directory sync, while marked missing whole registry, missing
entry, intent, corrupt/unreadable registry, and sync uncertainty return one
stable sanitized error preserving `errors.Is` classifications and omitting
paths, with master/detail/working bytes retained and no event or worker
started. Legacy unmarked records preserve empty-or-committed behavior, but
intent state and admission-registry errors fail closed for any ID. Explicit
`Resume` and `ResumeBatch` share the guard and remain independent of
`auto_resume`. Automatic startup selection is logic-only (no visual UI/control
changes and no claim of user-visible recovery): paused records follow
`general.auto_resume`; queued records marked `AdmissionManaged` also follow
`general.auto_resume`, so setting off never auto-schedules them and setting on
still requires durably confirmed committed admission (intent, missing, corrupt,
or sync-uncertain admission never schedules); legacy unmarked queued records
retain existing unconditional queue resume. Headless and managed servers share
`resumePausedDownloads`; TUI startup computes its `ResumeBatch` selection
after settings are applied. `--no-resume` semantics are preserved: standard
server `--no-resume` still skips the startup pass, and TUI `--no-resume` still
disables AutoResume (which now also suppresses admission-managed queued
records) while legacy unmarked queued behavior is unchanged. `DownloadStatus`
and `/list` expose only the non-sensitive `admission_managed` and optional
`scheduler_member` booleans (`true`/`false`; absent `admission_managed` means
provenance unknown and absent `scheduler_member` means scheduler-membership
unknown) with no paths or admission-registry details. `LocalDownloadService.List`
populates `scheduler_member` from its actual scheduler `GetAll` membership
snapshot when a scheduler is available: known `true` for scheduler entries and
known `false` for persisted-only entries; when no scheduler is available it
leaves membership absent (`nil`) instead of claiming persisted-only. A store
listing failure propagates as a fixed sanitized error preserving `errors.Is`
causes without leaking paths rather than returning a partial successful list.
TUI startup and live event-loss resync use that evidence: known live queued
records toggle Pause and are never auto-resumed, known persisted-only held
queued records toggle Resume and follow the admission/`auto_resume` startup
policy, and queued records with unknown membership (`nil`) are never
auto-resumed on startup and manual toggle neither guesses nor sends Pause/Resume,
instead showing a fixed sanitized actionable unconfirmed-state notice. Known
statuses retain Pause or Resume without automatic fallback or mutation. A remote
TUI receiving a queued record with absent provenance or membership from an
older/mixed-version server remains connected for manual inspection without
claiming exact scheduler control; automatic startup selection suppresses
unknown-provenance and unknown-membership queued records instead of guessing or
disconnecting, and no destructive or fallback action is issued automatically.
Held queued records remain manually resumable only with known persisted-only
membership, and event-loss resync uses the same live status/membership mapping
rather than the startup selector. The scheduler-membership snapshot race
remains, and failed stale Pause/Resume commands remain explicit errors.
Deterministic actual manager+store+scheduler regressions cover marked committed success,
marked intent/missing-whole-registry/missing-entry/corrupt/sync-failure
rejection, unmarked missing and committed legacy success, unmarked intent and
corrupt-registry rejection, and batch rejection/success isolation with
byte-identical rejection bytes, unrelated controls, synthetic state roots, and
bounded worker/server cleanup. Startup cleanup safety is separate: both
`NormalizeStaleDownloads` and `ValidateIntegrity` use strict nonmutating
master reads and check every row's admission state under the same `masterMu`
through a lock-held helper before path validation, metadata writes, or
deletion. Any managed row without durably confirmed committed admission, any
row intent, any admission registry read/decode/sync failure, or invalid or
duplicate IDs defers the entire operation with a stable sanitized typed error
preserving `errors.Is` causes and omitting paths, leaving mixed-store master,
detail, and working-reservation bytes exactly unchanged. Legacy unmarked rows
may continue only with no registry entry or durably confirmed committed state;
unrelated legacy cleanup is intentionally delayed while any row blocks, so a
deferred cleanup is not a completed recovery. Store regressions cover mixed
legacy+managed intent/missing/corrupt/sync failures, committed/legacy
controls, byte retention, strict unsupported-master non-deletion, invalid and
duplicate IDs, and bounded no-deadlock; a real `cmd` `runStartupIntegrityCheck`
integration covers a downloading managed row with a missing working file plus
an unrelated legacy row. Focused startup selection tests cover the shared server
startup function and TUI model `Init`/`ResumeBatch` plus manual Pause/Resume
key handling and live resync mapping on Linux and Windows with exact no-skip
gates, including settings on/off managed committed records, managed
intent/missing never scheduling, unchanged legacy unmarked queued behavior,
explicit manual resume with the setting off, real `LocalDownloadService` plus
real scheduler fixtures created through the intended lifecycle route for
persisted-only held versus scheduler-resident queued records on initial view
and resync with actual key handling and mixed-version JSON controls,
unknown-membership on/off auto-resume suppression with blocked manual toggles
and visible unconfirmed-state messages, nil-versus-false membership without a
scheduler, sanitized store-failure list/resync propagation, and an ambiguous
enqueue with post-rename directory-sync failure followed by store
close/reconfigure, confirmed committed state, and the in-process reopened-store
startup selection path (not a true process restart), using synthetic local HTTP
and bounded worker/handler cleanup. Marker resurrection, restart cleanup enforcement, and
public API outcome mapping remain incomplete and are not verified. The full
interactive TUI event loop, a full managed-server process, and real process
restart are not launched or exercised by tests; those process-level
limitations are reported rather than claimed verified. Its registry uses an
admission-specific bounded binary frame with magic, version, exact payload
length, canonically sorted entries, and a SHA-256 integrity digest. Decoding
rejects corrupted bytes, truncation, trailing data, and garbage inside a
lengthened declared frame, including when the framing/checksum itself is
consistent. The shared legacy history/detail `loadGob`/`atomicWrite` baseline
is restored unchanged; the strict reader/writer lives only in the admission
primitive. Encoding and the 64 MiB maximum are enforced before any temporary
file is created or renamed, and reads enforce the same bound, so an oversized
write preserves existing registry bytes and cannot produce an unreadable
registry.
Symlink rejection is asserted only where the host can create symlinks:
Linux/Unix run all assertions; on Windows symlink creation requires symlink
privilege (Developer Mode or elevation), and when that capability is
unavailable the test emits an explicit SKIP carrying the OS error. Both build
gates reject any SKIP line in the admission test output as a build failure
rather than reporting a silent false green; the non-symlink directory/special
path fail-closed assertions always run.

Both build scripts apply the state-lock patch strictly after the prompt patch
and the attempt-lifecycle patch strictly after the state lock, assert the
implementation markers and the absence of explicit daemon/foreground state-lock
release calls, keep all existing gates, and stage `state_lock_test.go` plus the
collision/attempt regression tests with exact single-`RUN`/`PASS`/no-`SKIP`
checks for the attempt lifecycle selection, including direct regressions for
unsupported-master preservation/admission, nil/stopped-bus unconfirmed removal,
pending-tombstone restart replay, stale/forged removal rejection, idempotent
directory-sync retry after rename-then-sync failure, detail-only removal,
queued non-inflight cancel settlement, held retry EventQueued pause/cancel
authority, terminal-aware queued/resumed event ordering, deterministic fast
completion and Pause-vs-Cancel/Pause-vs-Resume publication barriers with
unrelated progress and teardown, exact pause-before-resume event order,
bus-full/shutdown/timeout queued and resumed admission failures with queued
failures returning the exact committed-but-not-scheduled result and retaining
admission state, queued record/header metadata, and byte-identical working
reservation, resumed failures retaining paused bytes, no started task or hidden
transfer, held queued-publication concurrent Resume/Cancel serialization with
bounded teardown, explicit unconfirmed Pause/Resume failures,
retired-shortcut directory-sync failure/retry, startup integrity retaining
removed `.surge` bytes beside another record and preserving shared-pathname
retained bytes while retiring a hash-mismatched record, metadata rename-then-
sync uncertainty preserving both copies, disabled purge fail-closed behavior,
rm help consistency, and held retry-publication cancellation settlement. Both
build gates also run the focused admission-managed startup selection tests for
`./cmd` and `./internal/tui` with exact single-`RUN`/`PASS`/no-`SKIP` checks,
bounded clean environments/output, synthetic local HTTP, and bounded worker/
handler teardown; Windows restores the trusted `SystemRoot` for the networking
startup tests. Windows stages all collision-containment, collision
API, and state-lock Go tests before its gofmt gate and the gate covers all new
or modified Go sources plus those staged tests. Linux bounds every Go test,
state-lock compile/test-binary, and final build process with a per-process
wall-clock deadline, isolated-session process-group timeout/kill cleanup, and
strictly capped private capture; no raw logs are emitted. Managed/collision/
scheduler Go test processes use a minimal explicit clean environment allowlist
(no inherited CI secrets) and a fixed capped in-memory/private output bound
parsed for markers; raw logs are not emitted. Child fixture environments
likewise use a minimal
explicit allowlist (no `os.Environ` inheritance); they include the true trusted
`SystemRoot` on Windows and confine HOME/APPDATA/USERPROFILE/TEMP and all XDG
cache/config/data/runtime directories to the per-run directory before child
startup, and never print env. The test file covers exclusive/independent store
locks, canonical and symlink/reparse/hardlink fail-closed cases, Windows
SystemRoot restoration for both networking and canonical junction fallback,
targeted bounded restart-retry contention-before-release then
successful-acquire-after, retry timeout, non-contention fail-closed, and
env-flag consumption cases, plus a real-process production-startup test with
seeded store details and partial bytes verified unchanged after rejected
contenders (normal, managed, and `--reset-settings` conflicts), explicit
remote `--reset-settings` error, pinned-certificate TLS identity handshake
with wrong-token rejection before shutdown, independent-store control, a
successor started only after confirmed child exit, and stable lock file
inode/content plus seeded store bytes verified unchanged.

For the state-lock fixture, both production build gates run only bounded
in-process unit tests with an explicit clean child-environment allowlist (no
inherited CI secrets), required toolchain paths preserved, isolated
HOME/APPDATA/USERPROFILE/TEMP and XDG config/state/data/cache/runtime
directories set before the Go process starts, strictly capped private output
that is never emitted as raw logs, fixed failure enum output only, and exact
`RUN`/`PASS`/no-`SKIP` checks. On Linux every Go test, state-lock compile, direct
test binary, and final build process has its own wall-clock deadline,
isolated-session process-group timeout/kill cleanup, and private bounded log.
On Windows the direct state-lock test binary has that wall-clock kill/wait
bound; its compile step still relies on the job-level Actions timeout and its
process-tree teardown is not independently verified. Success tokens use the
fixed `SURGUI_STATE_LOCK_TEST` schema with `platform` and
`mode=in_process_only`. The Linux gate keeps its existing six in-process tests
(including canonical/symlink/hardlink cases; no subprocess fixture). The
Windows gate runs exactly the five tests whose bodies spawn no child processes
(exclusive/independent stores and restart-retry contention/timeout/
non-contention/env-flag) and never runs the canonical junction test or the
real-process fixture. The Windows marker is explicitly Windows in-process
only and reports real cross-process ownership and actual TUI restart as
`UNVERIFIED`, not a full safety pass:

```
SURGUI_STATE_LOCK_TEST platform=windows mode=in_process_only name=<test> run=RUN pass=PASS skip=NONE
SURGUI_STATE_LOCK_TEST_UNVERIFIED platform=windows scope=in_process_only real_cross_process_ownership=UNVERIFIED actual_tui_restart=UNVERIFIED full_safety_pass=NO reason=process_tree_teardown_unverifiable
```

Linux emits the matching `platform=linux` markers and likewise reports real
cross-process ownership and actual TUI restart as `UNVERIFIED`, not a full
safety pass. The existing test file is kept intact rather than deleted or
skipped; its real-process and Windows canonical junction subprocess cleanup
limitation remains documented here.

## Upstream license

`../../src-tauri/resources/Surge-LICENSE` is a byte-for-byte copy of the
upstream `LICENSE` at the pinned tag (MIT, Copyright (c) 2025 Junaid Islam).
Both build scripts `cmp` the archive's `LICENSE` against the committed copy
and abort on any difference. The file is bundled via Tauri `resources` (see
below), so every installer carries the upstream notice with its original
copyright.

## Reproducible builds

Toolchain: Go `1.26.0` (matches upstream `go.mod`'s `go 1.26.0`), set via
`actions/setup-go` in both manual workflows. Build flags are fixed:

- `CGO_ENABLED=0`
- `GOTOOLCHAIN=local` (refuse silent toolchain switching)
- `GOFLAGS=-trimpath`
- `GOMAXPROCS=2` and `GOMEMLIMIT=2GiB` (bounded CPU/memory on small hosts)
- `go test -p 1` (serial package tests)
- `go build -trimpath -ldflags="-s -w" -o <resource> .` from the extracted
  source root, with `GOOS`/`GOARCH` per target:
  - Linux x64: `GOOS=linux GOARCH=amd64` →
    `src-tauri/resources/surge-x86_64-unknown-linux-gnu`
  - Windows x64: `GOOS=windows GOARCH=amd64` →
    `src-tauri/resources/surge-x86_64-pc-windows-msvc.exe`

Temporary files live only in `./.surge-stage/` (gitignored, in-repo). The
scripts never touch `/tmp`, `$TMPDIR`, or anything outside the repo.

### Linux (manual workflow `.github/workflows/linux-build.yml`)

1. `actions/setup-go@v5` with `go-version: '1.26.0'`.
2. `bash scripts/build-surge-linux.sh` — fetch, SHA-256 gate, extract,
   license `cmp`, strict patch, `go build`, `chmod 0755`, resource checks.
3. Existing frontend checks, Rust checks, then
   `npm run tauri build -- --bundles deb,appimage`.
4. Pre-bundle resource check asserts the Linux binary exists and is
   executable (`test -x`).

### Windows (manual workflow `.github/workflows/windows-build.yml`)

1. `actions/setup-go@v5` with `go-version: '1.26.0'`.
2. `powershell scripts/build-surge-windows.ps1` — same gates as Linux
   (SHA-256 via `Get-FileHash`, `git apply --check`, license byte compare,
   `go build`), output `surge-x86_64-pc-windows-msvc.exe`.
3. Existing frontend checks, Rust checks, then
   `npm run tauri build -- --bundles nsis`.
4. Pre-bundle resource check asserts the `.exe` exists.

## Tauri resource destination and executability

`src-tauri/tauri.conf.json` declares:

```json
"resources": [
  "resources/Surge-LICENSE",
  "resources/surge-*"
]
```

Paths are relative to `src-tauri/`. The `surge-*` glob matches whichever
platform binary the current runner staged (Linux and Windows runners each
stage only their own binary), plus the always-present `Surge-LICENSE`.
Tauri copies these entries into the bundle at package time; the exact
installed on-disk paths are chosen by Tauri and the platform bundler and
are not asserted here.

Executability (checks cover the staged file only):

- Linux: the script runs `chmod 0755` on the staged
  `surge-x86_64-unknown-linux-gnu` and CI asserts `test -x` on that staged
  file before `tauri build`. The gate verifies the pre-bundle artifact; it
  does not assert the file mode of an installed copy.
- Windows: executability is by `.exe` extension; CI asserts the staged
  `.exe` exists. No `chmod` step.

## Explicit non-goals (not implemented here)

- No Tauri command, frontend UI, sidecar config, or daemon supervisor.
- No download of Surge at app runtime; the binary is baked in at CI time.
- No auto-update of the daemon, no version check phone-home.
- No `MSI` target change, no signing, no release publication.

## Re-verify locally (feasible without Rust/Go toolchains)

- `node --test` frontend tests, `npm run check`, `npm run build`.
- `node -e "JSON.parse(...tauri.conf.json)"` config syntax check.
- `git apply --check third-party/surge/surge-bind-loopback.patch`-style
  dry run needs the upstream tree; when it is unavailable, inspect the
  patch context against the documented upstream line instead.
- Full `go build` and `tauri build` require Go 1.26 and Rust respectively;
  those two steps run in CI.
