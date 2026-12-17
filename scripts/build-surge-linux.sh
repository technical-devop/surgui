#!/usr/bin/env bash
#
# Build pinned Surge v0.13.1 for Linux x64 with the loopback-only bind patch,
# then stage it as a Tauri resource.
#
# Groundwork only: fetch + verify + patch + compile + bundle. No runtime
# lifecycle, no GUI code, no daemon management, no network download at
# runtime.
#
# Rules enforced here:
# - Source comes ONLY from the official codeload archive for the pinned tag.
#   No `git clone` of Surge upstream.
# - SHA-256 of the archive is verified before extraction; any mismatch aborts.
# - The patch is applied with `git apply --check` first (strict, no fuzz);
#   any mismatch aborts (fail closed).
# - The patch must use traditional `--- a/...` / `+++ b/...` headers WITHOUT
#   `diff --git` lines: when this script runs `git apply` from the gitignored
#   staging subdir, hunks carrying `diff --git` headers are silently SKIPPED
#   (exit 0, nothing applied). The no-diff-git gate below fails the build if
#   that header ever reappears.
# - Post-apply content assertions verify the managed section is really
#   present (TLS-only, env-configured, no token persistence), the state-lock
#   patch is present (advisory/cooperating patched daemons only), and the
#   managed/lock tests are present; then the relevant Go tests run. Any
#   failure aborts. The state-lock gate is split into a separate compile step
#   (`go test -c` to a private staged executable) and direct execution of that
#   test binary for only the six selected no-child in-process tests. The
#   compile and test processes both use an explicit minimal environment
#   allowlist (toolchain paths plus isolated HOME/XDG/cache/temp, no inherited
#   CI secrets); raw output is never emitted or uploaded. The test binary is
#   supervised directly with a wall-clock deadline, kill/wait of the actual
#   process handle, and strictly capped private capture (cap+1 read, fail
#   closed above cap) with fixed failure enums. Compile may spawn tools, so it
#   relies on the existing per-job Actions timeout as its outer fallback; the
#   compile process-tree teardown is NOT independently verified. The
#   subprocess fixture is retained in the test file but excluded from build
#   gates. Linux keeps its existing canonical/symlink in-process state-lock
#   coverage. Real cross-process ownership and actual TUI restart are
#   UNVERIFIED, not a full safety pass.
# - All temporary files stay inside a unique, exclusively created per-run
#   directory under ./.surge-stage/ (gitignored), e.g.
#   ./.surge-stage/run-XXXXXX/. The script never deletes or overwrites any
#   preexisting file or directory under ./.surge-stage/; source, archive,
#   TMPDIR/TMP/TEMP, GOTMPDIR, GOCACHE, GOMODCACHE, and GOPATH all live
#   inside that per-run directory. Nothing is written to /tmp or other host
#   default cache locations. The only intended write outside the per-run
#   directory is the final Tauri resource binary at OUT below.
# - Upstream MIT notice is verified byte-for-byte against the committed copy.
set -euo pipefail

VERSION="$(tr -d ' \t\r\n' < "$(dirname "$0")/../third-party/surge/SURGE_VERSION")"
EXPECTED_SHA="$(tr -d ' \t\r\n' < "$(dirname "$0")/../third-party/surge/SURGE_SHA256")"
CODELOAD_URL="https://codeload.github.com/SurgeDM/Surge/tar.gz/refs/tags/${VERSION}"

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
STAGE="$REPO_ROOT/.surge-stage"
PATCH="$REPO_ROOT/third-party/surge/surge-bind-loopback.patch"
PATCH_COLLISION="$REPO_ROOT/third-party/surge/surge-collision-naming.patch"
PATCH_REPLACE="$REPO_ROOT/third-party/surge/surge-collision-replace.patch"
PATCH_PROMPT="$REPO_ROOT/third-party/surge/surge-collision-prompt.patch"
PATCH_STATE_LOCK="$REPO_ROOT/third-party/surge/surge-state-lock.patch"
OUT="$REPO_ROOT/src-tauri/resources/surge-x86_64-unknown-linux-gnu"
UPSTREAM_LICENSE_NAME="LICENSE"
COLLISION_TEST="$REPO_ROOT/third-party/surge/collision-naming_test.go"
COLLISION_API_TEST="$REPO_ROOT/third-party/surge/collision-api_test.go"
STATE_LOCK_TEST="$REPO_ROOT/third-party/surge/state_lock_test.go"
# Exactly six no-child in-process state-lock tests. The subprocess fixture is
# retained in state_lock_test.go but is not invoked in production build gates
# because whole process-tree/parent-child teardown cannot be guaranteed on
# ephemeral Actions without unverified bespoke kill logic.
STATE_LOCK_TEST_NAMES=(
  "TestSurguiStateLockExclusiveAndIndependentStore"
  "TestSurguiStateLockRestartRetryContentionThenAcquire"
  "TestSurguiStateLockRestartRetryTimeout"
  "TestSurguiStateLockRestartRetryFailsClosedOnNonContention"
  "TestSurguiStateLockRestartRetryEnvFlag"
  "TestSurguiStateLockCanonicalDirectoryAndAmbiguousFile"
)
STATE_LOCK_TEST_LOG_CAP=65536
SCHEDULER_TEST_NAMES=(
  "TestUniqueFilePath_Preservation"
)
COLLISION_API_TEST_NAMES=(
  "TestSurguiCollisionAskRealDestination"
  "TestSurguiCollisionAskDoesNotOverwriteLateDestination"
  "TestSurguiCollisionAskResolvesCategoryDestination"
  "TestSurguiCollisionAskCompletedHistoryStillQueues"
  "TestSurguiCollisionCompletedHistoryDownloadAnyway"
  "TestSurguiCollisionCompletedHistoryReplace"
  "TestSurguiCollisionCompletedHistoryCancel"
  "TestSurguiCollisionStalePersistedDownloadingRowDownloadAnyway"
  "TestSurguiCollisionActiveDuplicateBlocked"
  "TestSurguiCollisionLegacyDuplicateWarningStillRejects"
  "TestSurguiCollisionAskExtensionApprovalStillRejects"
  "TestSurguiCollisionExpiredPendingDecisionActivelyRemoved"
  "TestSurguiCollisionDecisionStoreRejectsPutAfterShutdown"
  "TestSurguiCollisionDecisionStoreConcurrentShutdownAndPut"
  "TestSurguiCollisionDecisionCancelIsSingleUse"
  "TestSurguiCollisionDecisionExtensionTimeoutPreservedInScope"
  "TestSurguiCollisionDecisionDownloadAnywayExtensionTimeout"
  "TestSurguiCollisionDecisionReplaceExtensionTimeout"
  "TestSurguiCollisionDecisionDownloadAnywayCreatesNumberedFile"
  "TestSurguiCollisionDecisionDownloadAnywayStillNumbersIfOriginalDisappears"
  "TestSurguiCollisionDecisionDownloadAnywayDoesNotOverwriteLateNumberedDestination"
  "TestSurguiCollisionDecisionReplaceKeepsOriginalBackup"
  "TestSurguiCollisionReplaceRejectsTargetChangedAfterPrompt"
  "TestSurguiCollisionReplaceStopsIfTargetChangesDuringTransfer"
  "TestSurguiCollisionReplacementTargetSnapshotRejectsSymlinkAndWorkingOnly"
  "TestSurguiCollisionDecisionRejectsMalformedRequestWithoutConsumingToken"
  "TestSurguiCollisionDecisionRejectsUnknownActionWithoutConsumingToken"
  "TestSurguiCollisionDecisionRejectsWrongMethodWithoutConsumingToken"
  "TestSurguiCollisionDecisionRejectsOversizeBodyWithoutConsumingToken"
  "TestSurguiCollisionRecoveryLookupRejectsUnauthorized"
  "TestSurguiCollisionRecoveryLookupRejectsWrongMethod"
  "TestSurguiCollisionRecoveryLookupReturnsBasenamesOnly"
  "TestSurguiCollisionRecoveryLookupMissingOrTamperedIsGeneric"
  "TestSurguiCollisionRecoveryLookupAfterRestart"
  "TestSurguiCollisionDecisionReplayActiveDuplicateBlocked"
)
COLLISION_TEST_NAME="TestCollisionNamingBrowserSuffixPreservesExistingFile"
REPLACEMENT_TEST_NAME="TestCollisionNamingReplacePolicyPreservesOriginalAsBackup"
COLLISION_TEST_NAMES=(
  "$COLLISION_TEST_NAME"
  "$REPLACEMENT_TEST_NAME"
  "TestCollisionAskInferredFilenameWhenProbeFails"
  "TestCollisionAskLenientContentDispositionFilenameNoOverwrite"
  "TestCollisionAskConcurrentSameURLAdmissionBlocked"
  "TestCollisionReplaceSkipsPreexistingBackupNames"
  "TestCollisionReplaceRejectsNonRegularFiles"
  "TestCollisionReplaceRetainsBackupAndWorkingOnPublishFailure"
  "TestCollisionReplaceDoesNotClobberRacingDestination"
  "TestCollisionReplaceFailsClosedWhenNoReplaceUnsupported"
  "TestCollisionReplaceFailsClosedWhenDestinationChangedBeforeBackupMove"
  "TestCollisionReplacePolicyRejectedWithoutMutation"
  "TestCollisionReplaceReplayWithoutAuthorizationFailsClosed"
  "TestCollisionReplaceIntegrityFailureBeforeBackup"
  "TestCollisionReplaceAuthorizedRejectsSymlinkTarget"
  "TestCollisionReplaceDuplicateCompletionClaimsAuthorizationOnce"
  "TestCollisionReplaceResumeRequiresLiveAuthorization"
  "TestCollisionReplaceConcurrentBindClaimsOnce"
  "TestCollisionReplaceCancelRevokesAuthorizationOnce"
  "TestCollisionReplaceCancellationCannotReturnBeforePublication"
  "TestCollisionReplaceCancelDuringPublicationPersistenceWindow"
  "TestCollisionReplaceCancelBeforeCompletionDoesNotResurrectRecord"
  "TestCollisionReplaceLateEventErrorAfterRemovalDoesNotResurrectRecord"
  "TestCollisionReplaceTerminalPersistenceFailureRetainsPublishedTarget"
  "TestCollisionReplaceRemovalEventRevokesAuthorizationOnce"
  "TestCollisionReplaceIntegrityFailureRevokesAuthorizationOnce"
  "TestCollisionReplacePauseDoesNotRevokeAuthorization"
  "TestCollisionReplaceEnqueueCleanupFailureIsStable"
  "TestCollisionReplaceErrorEventStaysGeneric"
  "TestCollisionReplaceSchedulerHashMismatchRevokesAuthorization"
  "TestCollisionReplaceFailsClosedWhenWorkingBytesChangeBeforeLifecycleRename"
  "TestCollisionReplaceStableWorkingBytesMatchingDigestPublishes"
  "TestCollisionReplaceWorkingDigestRecheckPublishesMatchingBytes"
  "TestCollisionReplaceWorkingDigestRecheckPreservesNoDigestBehavior"
  "TestCollisionReplaceWorkingDigestRecheckFailsClosedOnMismatchWithoutReplay"
  "TestCollisionReplaceWorkingDigestRecheckFailsClosedOnOpenError"
  "TestCollisionReplaceWorkingDigestRecheckFailsClosedOnReadError"
  "TestCollisionReplaceWorkingDigestRecheckFailsClosedOnPathChange"
  "TestCollisionReplaceWorkingDigestRecheckDoesNotBlockOnSubstitutedSpecialFile"
  "TestCollisionReplaceWorkingDigestRecheckHonorsCancellation"
  "TestCollisionReplaceCancelDuringSlowWorkingHashIsBounded"
  "TestCollisionReplaceSparseErrorEventPreservesMarker"
  "TestCollisionReplaceSparseErrorEventPreservesDigestIntent"
  "TestCollisionReplaceSparseErrorEventSavedSnapshotPreservesDigestIntent"
  "TestCollisionReplaceEventErrorSerializedWithCancel"
  "TestCollisionReplaceCancelWinsEventErrorPublicationGate"
  "TestCollisionReplaceRecoveryManifestPersistsExactMapping"
  "TestCollisionReplaceRecoveryFailsClosedOnPreexistingCandidateOrManifest"
  "TestCollisionReplaceRecoveryManifestWriteFailurePreservesFiles"
  "TestCollisionReplaceRecoveryPostBackupPublishFailureRequiresRecovery"
  "TestCollisionReplaceRecoveryManifestLookupRejectsTampering"
  "TestCollisionReplaceRecoverySurvivesChildProcessCrash"
  "TestCollisionReplaceRecoveryCrashChildHelper"
  "TestCollisionReplaceRecoveryPartialManifestWriteFailsClosed"
  "TestCollisionReplaceRecoveryManifestSyncFailureFailsClosed"
  "TestCollisionReplaceRecoveryManifestCloseFailureFailsClosed"
  "TestCollisionReplaceRecoveryRestrictiveUmaskFailsClosed"
  "TestCollisionReplaceRecoveryManifestHasNoSensitiveData"
  "TestCollisionReplaceRecoveryWindowsPrivacyIsDataMinimization"
  "TestCollisionReplaceRecoveryRejectsInvalidPathsBeforeMove"
  "TestCollisionReplaceRecoveryManifestReopenFailurePreservesFiles"
  "TestCollisionReplaceRecoveryStatusReportsExistenceOnly"
  "TestCollisionReplaceRecoveryMappingIndependentLifecycle"
  "TestCollisionReplaceRecoveryLookupAnchoredAcrossCategoryMove"
  "TestCollisionReplaceRecoveryMappingCommitFailurePreservesFiles"
  "TestCollisionReplaceRecoveryMappingFailureRetainsSubstitutedMarker"
  "TestCollisionReplaceRecoveryManifestReadDoesNotBlockOnSubstitutedSpecialFile"
  "TestCollisionReplacementCancelUnderEventBackpressureMakesProgress"
  "TestCollisionEnqueueUnderEventBackpressureMakesProgress"
  "TestCollisionMixedPolicyConcurrentSameURLAdmissionBlocked"
  "TestCollisionAskFinalizingSameURLAdmissionBlocked"
)

echo "Surge pinned build: version=${VERSION}"
echo "Surge pinned build: codeload=${CODELOAD_URL}"

mkdir -p "$STAGE"

# Narrow regression guard: fixed legacy staging paths must never be deleted
# or reused. This script contains no `rm -rf`/`rm -f` of staging content;
# per-run state lives only under a fresh, exclusively created $RUN_DIR.
if [ "$STAGE" != "$REPO_ROOT/.surge-stage" ]; then
  echo "ERROR: staging dir escaped repo confinement: $STAGE" >&2
  exit 1
fi
# VERSION is interpolated into a filename: fail closed on path separators.
if [[ "$VERSION" =~ [^A-Za-z0-9._-] ]]; then
  echo "ERROR: unsafe VERSION for staging filename: $VERSION" >&2
  exit 1
fi

# Exclusively create a unique per-run directory; never reuse or overwrite.
RUN_DIR="$(mktemp -d "$STAGE/run-XXXXXX")"
# Confinement regression check: RUN_DIR must stay under $STAGE.
case "$RUN_DIR" in
  "$STAGE"/run-*) ;;
  *) echo "ERROR: per-run dir escaped staging confinement: $RUN_DIR" >&2; exit 1 ;;
esac

ARCHIVE="$RUN_DIR/surge-${VERSION}.tar.gz"
SRC_PARENT="$RUN_DIR/src"
SRC_DIR="$SRC_PARENT/Surge-${VERSION#v}"
COLLISION_TEST_DEST="$SRC_DIR/internal/orchestrator/collision-naming_test.go"
COLLISION_API_TEST_DEST="$SRC_DIR/cmd/collision-api_test.go"
STATE_LOCK_TEST_DEST="$SRC_DIR/cmd/state_lock_test.go"
RUN_TMP="$RUN_DIR/sandbox-tmp"
RUN_GOTMP="$RUN_DIR/gotmp"
RUN_GOCACHE="$RUN_DIR/gocache"
RUN_GOMODCACHE="$RUN_DIR/gomodcache"
RUN_GOPATH="$RUN_DIR/gopath"
RUN_USER_HOME="$RUN_DIR/user-home"
RUN_XDG_CONFIG="$RUN_USER_HOME/xdg-config"
RUN_XDG_STATE="$RUN_USER_HOME/xdg-state"
RUN_XDG_DATA="$RUN_USER_HOME/xdg-data"
RUN_XDG_CACHE="$RUN_USER_HOME/xdg-cache"
RUN_XDG_RUNTIME="$RUN_USER_HOME/xdg-runtime"
RUN_XDG_CONFIG_DIRS="$RUN_USER_HOME/xdg-config-dirs"
RUN_XDG_DATA_DIRS="$RUN_USER_HOME/xdg-data-dirs"
RUN_APPDATA="$RUN_USER_HOME/appdata"
RUN_LOCALAPPDATA="$RUN_USER_HOME/localappdata"
COLLISION_TEST_LOG="$RUN_DIR/collision-naming-test.log"
COLLISION_API_TEST_LOG="$RUN_DIR/collision-api-test.log"
STATE_LOCK_TEST_LOG="$RUN_DIR/state-lock-test.log"
STATE_LOCK_TEST_BIN="$RUN_DIR/cmd-state-lock.test"
SCHEDULER_TEST_LOG="$RUN_DIR/scheduler-filename-test.log"

# Never overwrite preexisting data: every per-run path must be absent
# (mktemp guarantees a fresh $RUN_DIR, so presence means a bug or collision).
for p in "$ARCHIVE" "$SRC_PARENT" "$SRC_DIR" "$COLLISION_TEST_DEST" "$COLLISION_API_TEST_DEST" "$STATE_LOCK_TEST_DEST" "$RUN_TMP" "$RUN_GOTMP" "$RUN_GOCACHE" "$RUN_GOMODCACHE" "$RUN_GOPATH" "$RUN_USER_HOME" "$RUN_XDG_CONFIG" "$RUN_XDG_STATE" "$RUN_XDG_DATA" "$RUN_XDG_CACHE" "$RUN_XDG_RUNTIME" "$RUN_XDG_CONFIG_DIRS" "$RUN_XDG_DATA_DIRS" "$RUN_APPDATA" "$RUN_LOCALAPPDATA" "$COLLISION_TEST_LOG" "$COLLISION_API_TEST_LOG" "$STATE_LOCK_TEST_LOG" "$STATE_LOCK_TEST_BIN" "$SCHEDULER_TEST_LOG"; do
  case "$p" in
    "$RUN_DIR"/*) ;;
    *) echo "ERROR: per-run path escaped confinement: $p" >&2; exit 1 ;;
  esac
  if [ -e "$p" ]; then
    echo "ERROR: refusing to overwrite preexisting path: $p" >&2
    exit 1
  fi
done

mkdir -p "$SRC_PARENT" "$RUN_TMP" "$RUN_GOTMP" "$RUN_GOCACHE" "$RUN_GOMODCACHE" "$RUN_GOPATH" "$RUN_USER_HOME" "$RUN_XDG_CONFIG" "$RUN_XDG_STATE" "$RUN_XDG_DATA" "$RUN_XDG_CACHE" "$RUN_XDG_RUNTIME" "$RUN_XDG_CONFIG_DIRS" "$RUN_XDG_DATA_DIRS" "$RUN_APPDATA" "$RUN_LOCALAPPDATA"
# Confine child-process temp (curl/tar/sha256sum) to the per-run dir.
export TMPDIR="$RUN_TMP" TMP="$RUN_TMP" TEMP="$RUN_TMP" GOTMPDIR="$RUN_GOTMP"
# Confine user/home and XDG directories so cached XDG paths cannot escape.
export HOME="$RUN_USER_HOME" USERPROFILE="$RUN_USER_HOME" APPDATA="$RUN_APPDATA" LOCALAPPDATA="$RUN_LOCALAPPDATA"
export XDG_CONFIG_HOME="$RUN_XDG_CONFIG" XDG_STATE_HOME="$RUN_XDG_STATE" XDG_DATA_HOME="$RUN_XDG_DATA" XDG_CACHE_HOME="$RUN_XDG_CACHE" XDG_RUNTIME_DIR="$RUN_XDG_RUNTIME" XDG_CONFIG_DIRS="$RUN_XDG_CONFIG_DIRS" XDG_DATA_DIRS="$RUN_XDG_DATA_DIRS"
# Confine Go caches to the per-run dir so no host default cache is touched.
export GOCACHE="$RUN_GOCACHE" GOMODCACHE="$RUN_GOMODCACHE" GOPATH="$RUN_GOPATH"

# Explicit clean allowlist for the state-lock compile and direct test-binary
# processes: never inherit CI secrets or ambient Go/user configuration. Keep
# the toolchain path plus isolated HOME/XDG/cache/temp locations inside RUN_DIR.
STATE_LOCK_CLEAN_ENV=(
  "PATH=${PATH}"
  "HOME=${RUN_USER_HOME}"
  "USERPROFILE=${RUN_USER_HOME}"
  "APPDATA=${RUN_APPDATA}"
  "LOCALAPPDATA=${RUN_LOCALAPPDATA}"
  "XDG_CONFIG_HOME=${RUN_XDG_CONFIG}"
  "XDG_STATE_HOME=${RUN_XDG_STATE}"
  "XDG_DATA_HOME=${RUN_XDG_DATA}"
  "XDG_CACHE_HOME=${RUN_XDG_CACHE}"
  "XDG_RUNTIME_DIR=${RUN_XDG_RUNTIME}"
  "XDG_CONFIG_DIRS=${RUN_XDG_CONFIG_DIRS}"
  "XDG_DATA_DIRS=${RUN_XDG_DATA_DIRS}"
  "TMPDIR=${RUN_TMP}"
  "TMP=${RUN_TMP}"
  "TEMP=${RUN_TMP}"
  "GOTMPDIR=${RUN_GOTMP}"
  "GOCACHE=${RUN_GOCACHE}"
  "GOMODCACHE=${RUN_GOMODCACHE}"
  "GOPATH=${RUN_GOPATH}"
  "CGO_ENABLED=0"
  "GOTOOLCHAIN=local"
  "GOFLAGS=-trimpath"
  "GOPROXY=off"
  "GOSUMDB=off"
  "GOMAXPROCS=2"
  "GOMEMLIMIT=2GiB"
)
if [ -n "${GOROOT:-}" ]; then
  STATE_LOCK_CLEAN_ENV+=("GOROOT=${GOROOT}")
fi

echo "Downloading pinned Surge source archive (in-repo staging only)..."
curl -sSL --fail --retry 3 --max-time 300 -o "$ARCHIVE" "$CODELOAD_URL"

echo "Verifying SHA-256 (fail closed on mismatch)..."
echo "${EXPECTED_SHA}  ${ARCHIVE}" | sha256sum -c -

echo "Extracting archive..."
tar -xzf "$ARCHIVE" -C "$SRC_PARENT"

if [ ! -f "$SRC_DIR/go.mod" ]; then
  echo "ERROR: expected source root not found: $SRC_DIR/go.mod" >&2
  exit 1
fi

echo "Verifying upstream MIT notice matches committed copy..."
if ! cmp -s "$SRC_DIR/$UPSTREAM_LICENSE_NAME" "$REPO_ROOT/src-tauri/resources/Surge-LICENSE"; then
  echo "ERROR: src-tauri/resources/Surge-LICENSE differs from upstream $UPSTREAM_LICENSE_NAME for ${VERSION}." >&2
  echo "Refusing to build: re-copy the upstream file verbatim instead of editing it." >&2
  exit 1
fi

echo "Verifying patches have no diff --git headers (silently skipped under staging)..."
for patch_file in "$PATCH" "$PATCH_COLLISION" "$PATCH_REPLACE" "$PATCH_PROMPT" "$PATCH_STATE_LOCK"; do
  if grep -q '^diff --git' "$patch_file"; then
    echo "ERROR: $patch_file contains 'diff --git' headers, which git apply silently skips" >&2
    echo "when run from the gitignored staging subdir. Use traditional headers only." >&2
    exit 1
  fi
done

echo "Applying loopback patch strictly (fail closed on mismatch)..."
(
  cd "$SRC_DIR"
  git apply --check --verbose "$PATCH"
  git apply --verbose "$PATCH"
)

echo "Applying collision naming patch strictly after loopback (fail closed on mismatch)..."
(
  cd "$SRC_DIR"
  if ! git apply --check --verbose "$PATCH_COLLISION"; then
    echo "ERROR: collision naming patch check failed" >&2
    exit 1
  fi
  if ! git apply --verbose "$PATCH_COLLISION"; then
    echo "ERROR: collision naming patch apply failed" >&2
    exit 1
  fi
)

echo "Applying collision replace lifecycle patch (authorized replacement only) strictly after naming (fail closed on mismatch)..."
(
  cd "$SRC_DIR"
  if ! git apply --check --verbose "$PATCH_REPLACE"; then
    echo "ERROR: collision replace patch check failed" >&2
    exit 1
  fi
  if ! git apply --verbose "$PATCH_REPLACE"; then
    echo "ERROR: collision replace patch apply failed" >&2
    exit 1
  fi
)

echo "Applying opt-in collision prompt patch strictly after replace (fail closed on mismatch)..."
(
  cd "$SRC_DIR"
  if ! git apply --check --verbose "$PATCH_PROMPT"; then
    echo "ERROR: collision prompt patch check failed" >&2
    exit 1
  fi
  if ! git apply --verbose "$PATCH_PROMPT"; then
    echo "ERROR: collision prompt patch apply failed" >&2
    exit 1
  fi
)

echo "Applying store-scoped advisory state lock patch strictly after prompt (fail closed on mismatch)..."
(
  cd "$SRC_DIR"
  if ! git apply --check --verbose "$PATCH_STATE_LOCK"; then
    echo "ERROR: store state lock patch check failed" >&2
    exit 1
  fi
  if ! git apply --verbose "$PATCH_STATE_LOCK"; then
    echo "ERROR: store state lock patch apply failed" >&2
    exit 1
  fi
)

echo "Verifying patched bind host defaults to loopback..."
HTTP_SERVER_GO="$SRC_DIR/cmd/root_http_server.go"
SETTINGS_GO="$SRC_DIR/internal/config/settings.go"
DEFAULT_COUNT="$(grep -Fc 'DefaultBindHost = "127.0.0.1"' "$SETTINGS_GO" || true)"
DEFAULT_COUNT="${DEFAULT_COUNT:-0}"
if [ "$DEFAULT_COUNT" -ne 1 ]; then
  echo "ERROR: expected exactly 1 loopback DefaultBindHost line, found ${DEFAULT_COUNT}." >&2
  exit 1
fi
OLD_COUNT="$(grep -Fc 'DefaultBindHost = "0.0.0.0"' "$SETTINGS_GO" || true)"
OLD_COUNT="${OLD_COUNT:-0}"
if [ "$OLD_COUNT" -ne 0 ]; then
  echo "ERROR: upstream 0.0.0.0 bind default still present after patch (${OLD_COUNT} occurrence(s))." >&2
  exit 1
fi
if ! grep -Fq 'if strings.TrimSpace(sVal) == LoopbackBindHost' "$SETTINGS_GO"; then
  echo "ERROR: bind_host validator does not reject non-loopback addresses." >&2
  exit 1
fi

echo "Verifying Surgui-managed section (TLS-only, env-configured)..."
MANAGED_SECTION="$(sed -n '/Surgui-managed Surge server (TLS-only loopback/,$p' "$HTTP_SERVER_GO")"
if [ -z "$MANAGED_SECTION" ]; then
  echo "ERROR: managed section marker not found in $HTTP_SERVER_GO (patch skipped?)." >&2
  exit 1
fi
# Code lines only: strip full-line comments so doc mentions do not trip guards.
MANAGED_CODE="$(printf '%s\n' "$MANAGED_SECTION" | grep -v '^[[:space:]]*//' || true)"
for required in \
  'surguiManagedHost = "127.0.0.1"' \
  'func surguiManagedConfigFromEnv' \
  'func bindSurguiManagedListener' \
  'func loadSurguiManagedCert' \
  'func newSurguiManagedServer' \
  'func runSurguiManagedServer' \
  'surgui-managed-server' \
  'ServeTLS' \
  'X509KeyPair' \
  'TLSConfig' \
  'MinVersion' \
  'SURGUI_PORT' \
  'SURGUI_TLS_CERT_PEM' \
  'SURGUI_TLS_KEY_PEM' \
  'SURGUI_AUTH_TOKEN'; do
  if ! printf '%s\n' "$MANAGED_SECTION" | grep -Fq "$required"; then
    echo "ERROR: managed section lacks required marker: $required" >&2
    exit 1
  fi
done
# Fail closed on insecure fallbacks, file-based TLS, or token persistence:
# no plaintext Serve/ListenAndServe, no port scan, no token-file writes,
# no legacy token inputs, no TLS file paths, no file-based cert loader,
# no raw cert/key error details.
for forbidden in \
  '.Serve(' \
  'ListenAndServe' \
  'findAvailablePort' \
  'bindServerListener' \
  'persistAuthToken' \
  'ensureAuthToken' \
  'writeTokenToFile' \
  'resolveServerToken' \
  'resolveTokenPath' \
  'WriteFile' \
  'ReadFile' \
  'LoadX509KeyPair' \
  'SURGUI_TLS_CERT_FILE' \
  'SURGUI_TLS_KEY_FILE' \
  'certFile' \
  'keyFile' \
  'CERT_FILE' \
  'KEY_FILE' \
  'cert/key: %v' \
  'SURGE_TOKEN'; do
  if printf '%s\n' "$MANAGED_CODE" | grep -Fq "$forbidden"; then
    echo "ERROR: managed section contains forbidden marker: $forbidden" >&2
    exit 1
  fi
done

echo "Verifying managed tests are present in cmd_test.go..."
CMD_TEST_GO="$SRC_DIR/cmd/cmd_test.go"
TEST_SECTION="$(sed -n '/Tests for the Surgui-managed server/,$p' "$CMD_TEST_GO")"
if [ -z "$TEST_SECTION" ]; then
  echo "ERROR: managed test section marker not found in $CMD_TEST_GO (patch skipped?)." >&2
  exit 1
fi
for t in \
  'func TestSurguiManaged_ConfigMissingFailsClosed' \
  'func TestSurguiManaged_ConfigInvalidPortFailsClosed' \
  'func TestSurguiManaged_ConfigBadTokenFailsClosed' \
  'func TestSurguiManaged_ConfigValid' \
  'func TestSurguiManaged_BindsLoopbackOnly' \
  'func TestSurguiManaged_TLSListenerServesHTTPS' \
  'func TestSurguiManaged_NoPlaintextFallback' \
  'func TestSurguiManaged_PortCollisionFailsClosed' \
  'func TestSurguiManaged_WrongCertFailsClosed' \
  'func TestSurguiManaged_TokenNotPersisted' \
  'func TestSurguiManaged_BindHostDefaultsToLoopback' \
  'func TestSurguiManaged_DefaultServerListenerBindsLoopback' \
  'func TestSurguiManaged_NonLoopbackBindHostFailsBeforeListen'; do
  if ! printf '%s\n' "$TEST_SECTION" | grep -Fq "$t"; then
    echo "ERROR: managed test missing: $t" >&2
    exit 1
  fi
done

echo "Verifying managed tests use in-memory PEM contract (no TLS files)..."
for required in \
  'SURGUI_TLS_CERT_PEM' \
  'SURGUI_TLS_KEY_PEM' \
  'makeSurguiTestCertPEM' \
  'ServeTLS(ln, "", "")' \
  'TLSConfig'; do
  if ! printf '%s\n' "$TEST_SECTION" | grep -Fq "$required"; then
    echo "ERROR: managed tests lack required PEM marker: $required" >&2
    exit 1
  fi
done
for forbidden in \
  'SURGUI_TLS_CERT_FILE' \
  'SURGUI_TLS_KEY_FILE' \
  'LoadX509KeyPair' \
  'writeSurguiTestCertFiles' \
  'CERT_FILE' \
  'KEY_FILE'; do
  if printf '%s\n' "$TEST_SECTION" | grep -Fq "$forbidden"; then
    echo "ERROR: managed tests contain forbidden file-based TLS marker: $forbidden" >&2
    exit 1
  fi
done

echo "Verifying store-scoped advisory state lock patch content..."
STATE_LOCK_GO="$SRC_DIR/cmd/state_store_lock.go"
STATE_OWNERSHIP_GO="$SRC_DIR/cmd/state_ownership.go"
RESTART_HANDOFF_UNIX_GO="$SRC_DIR/cmd/restart_handoff_unix.go"
RESTART_HANDOFF_WINDOWS_GO="$SRC_DIR/cmd/restart_handoff_windows.go"
for required_file in \
  "$STATE_LOCK_GO" \
  "$SRC_DIR/cmd/state_store_lock_unix.go" \
  "$SRC_DIR/cmd/state_store_lock_windows.go" \
  "$STATE_OWNERSHIP_GO" \
  "$RESTART_HANDOFF_UNIX_GO" \
  "$RESTART_HANDOFF_WINDOWS_GO"; do
  if [ ! -f "$required_file" ]; then
    echo "ERROR: store state lock patch file missing: $required_file" >&2
    exit 1
  fi
done
for required in \
  'const stateStoreLockFilename = ".surge-state.lock"' \
  'ErrStateStoreInUse' \
  'ErrStateStoreLockUnavailable' \
  'func AcquireStateStoreLock' \
  'validateStateStoreLayout' \
  'isUnsafeStateReparse' \
  'cooperating patched Surge' \
  'not fenced by this lock'; do
  if ! grep -Fq "$required" "$STATE_LOCK_GO"; then
    echo "ERROR: store state lock patch lacks required marker: $required" >&2
    exit 1
  fi
done
if grep -Fq 'os.Remove' "$STATE_LOCK_GO"; then
  echo "ERROR: store state lock implementation must never unlink the lock file." >&2
  exit 1
fi
for required in \
  'isUnsafeStateReparse' \
  'validateStateRegularFile' \
  'validateStateLockHandle'; do
  if ! grep -Fq "$required" "$SRC_DIR/cmd/state_store_lock_unix.go"; then
    echo "ERROR: store state lock unix implementation lacks required marker: $required" >&2
    exit 1
  fi
  if ! grep -Fq "$required" "$SRC_DIR/cmd/state_store_lock_windows.go"; then
    echo "ERROR: store state lock windows implementation lacks required marker: $required" >&2
    exit 1
  fi
done
for required in 'O_NOFOLLOW' 'Nlink'; do
  if ! grep -Fq "$required" "$SRC_DIR/cmd/state_store_lock_unix.go"; then
    echo "ERROR: store state lock unix implementation lacks required marker: $required" >&2
    exit 1
  fi
done
for required in 'FILE_ATTRIBUTE_REPARSE_POINT' 'NumberOfLinks'; do
  if ! grep -Fq "$required" "$SRC_DIR/cmd/state_store_lock_windows.go"; then
    echo "ERROR: store state lock windows implementation lacks required marker: $required" >&2
    exit 1
  fi
done
for required in \
  'acquireLocalStateStoreOwnership' \
  'acquireStateStoreLockWithRetry' \
  'consumeRestartStateLockRetry' \
  'restartStateLockRetryEnv' \
  'restartStateLockRetryTimeout' \
  'restartStateLockRetryInterval' \
  '!errors.Is(err, ErrStateStoreInUse)' \
  'makeLocalOwnershipRelease' \
  'retainStateStoreLockUntilProcessExit' \
  'ErrResetSettingsWithRemote' \
  'store.CloseDB()'; do
  if ! grep -Fq "$required" "$STATE_OWNERSHIP_GO"; then
    echo "ERROR: state ownership helper lacks required marker: $required" >&2
    exit 1
  fi
done
if grep -Fq 'stateLock.Release' "$STATE_OWNERSHIP_GO"; then
  echo "ERROR: daemon ownership helper must not explicitly release the state lock." >&2
  exit 1
fi
for required in \
  'runRestartedProcess' \
  'resolveHostTarget()' \
  'ErrResetSettingsWithRemote'; do
  if ! grep -Fq "$required" "$SRC_DIR/cmd/root.go"; then
    echo "ERROR: daemon root lacks required marker: $required" >&2
    exit 1
  fi
done
if grep -Fq 'awaitRestartHandoffOwnerExit' "$SRC_DIR/cmd/root.go" || grep -Fq 'awaitRestartHandoffOwnerExit' "$RESTART_HANDOFF_UNIX_GO" || grep -Fq 'awaitRestartHandoffOwnerExit' "$RESTART_HANDOFF_WINDOWS_GO"; then
  echo "ERROR: restart handoff owner-wait path must be removed." >&2
  exit 1
fi
for required in 'runRestartedProcess'; do
  if ! grep -Fq "$required" "$RESTART_HANDOFF_UNIX_GO"; then
    echo "ERROR: unix restart handoff lacks required marker: $required" >&2
    exit 1
  fi
done
if grep -Fq 'restartStateLockRetryEnv' "$RESTART_HANDOFF_UNIX_GO"; then
  echo "ERROR: unix restart exec must preserve its environment behavior." >&2
  exit 1
fi
for required in 'runRestartedProcess' 'restartStateLockRetryEnv' 'cmd.Start()'; do
  if ! grep -Fq "$required" "$RESTART_HANDOFF_WINDOWS_GO"; then
    echo "ERROR: windows restart handoff lacks required marker: $required" >&2
    exit 1
  fi
done
if grep -Eq 'SURGUI_RESTART_PARENT_HANDLE|DuplicateHandle|AdditionalInheritedHandles|WaitForSingleObject|GetCurrentProcess' "$RESTART_HANDOFF_WINDOWS_GO"; then
  echo "ERROR: windows restart handoff must not pass or wait on process handles." >&2
  exit 1
fi
if grep -Fq 'stateLock.Release' "$SRC_DIR/cmd/root.go" || grep -Fq 'stateLock.Release' "$SRC_DIR/cmd/server.go" || grep -Fq 'stateLock.Release' "$SRC_DIR/cmd/root_http_server.go"; then
  echo "ERROR: daemon root must not explicitly release the state lock." >&2
  exit 1
fi
if grep -Fq 'storeLock.Release' "$SRC_DIR/cmd/fetch_session.go"; then
  echo "ERROR: foreground fetch session must not explicitly release the state lock." >&2
  exit 1
fi

echo "Checking gofmt on patched files..."
GOFMT_OUT=""
GOFMT_STATUS=0
GOFMT_OUT="$(gofmt -l "$HTTP_SERVER_GO" "$CMD_TEST_GO" "$SETTINGS_GO" "$STATE_LOCK_GO" "$SRC_DIR/cmd/state_store_lock_unix.go" "$SRC_DIR/cmd/state_store_lock_windows.go" "$STATE_OWNERSHIP_GO" "$RESTART_HANDOFF_UNIX_GO" "$RESTART_HANDOFF_WINDOWS_GO" "$SRC_DIR/cmd/root.go" "$SRC_DIR/cmd/server.go" "$SRC_DIR/cmd/fetch_session.go")" || GOFMT_STATUS=$?
if [ "$GOFMT_STATUS" -ne 0 ]; then
  echo "ERROR: gofmt execution failed with exit code ${GOFMT_STATUS}." >&2
  exit 1
fi
if [ -n "$GOFMT_OUT" ]; then
  echo "ERROR: patched files not gofmt-clean: $GOFMT_OUT" >&2
  exit 1
fi

echo "Running managed + related Go tests (fail closed)..."
(
  cd "$SRC_DIR"
  CGO_ENABLED=0 GOTOOLCHAIN=local GOMAXPROCS=2 GOMEMLIMIT=2GiB GOFLAGS=-trimpath \
    TMPDIR="$RUN_TMP" TMP="$RUN_TMP" TEMP="$RUN_TMP" GOTMPDIR="$RUN_GOTMP" \
    GOCACHE="$RUN_GOCACHE" GOMODCACHE="$RUN_GOMODCACHE" GOPATH="$RUN_GOPATH" \
    go test -p 1 ./cmd/ -run 'TestSurguiManaged|TestFindAvailablePort|TestStartHTTPServer|TestBindServerListener' -count=1 -v
)

echo "Copying collision naming regression test into staged orchestrator (no overwrite)..."
if [ ! -f "$COLLISION_TEST" ]; then
  echo "ERROR: collision naming test source missing: $COLLISION_TEST" >&2
  exit 1
fi
if [ -e "$COLLISION_TEST_DEST" ]; then
  echo "ERROR: refusing to overwrite staged collision naming test: $COLLISION_TEST_DEST" >&2
  exit 1
fi
cp -- "$COLLISION_TEST" "$COLLISION_TEST_DEST"
if ! cmp -s "$COLLISION_TEST" "$COLLISION_TEST_DEST"; then
  echo "ERROR: staged collision naming test differs from source: $COLLISION_TEST_DEST" >&2
  exit 1
fi
COLLISION_RUN_PATTERN=""
for name in "${COLLISION_TEST_NAMES[@]}"; do
  if ! grep -Fq "func ${name}(t *testing.T)" "$COLLISION_TEST_DEST"; then
    echo "ERROR: staged collision naming test lacks expected test: $name" >&2
    exit 1
  fi
  if [ -z "$COLLISION_RUN_PATTERN" ]; then
    COLLISION_RUN_PATTERN="$name"
  else
    COLLISION_RUN_PATTERN="${COLLISION_RUN_PATTERN}|${name}"
  fi
done

echo "Running collision naming regression tests (fail closed)..."
COLLISION_TEST_STATUS=0
(
  cd "$SRC_DIR"
  CGO_ENABLED=0 GOTOOLCHAIN=local GOMAXPROCS=2 GOMEMLIMIT=2GiB GOFLAGS=-trimpath \
    TMPDIR="$RUN_TMP" TMP="$RUN_TMP" TEMP="$RUN_TMP" GOTMPDIR="$RUN_GOTMP" \
    GOCACHE="$RUN_GOCACHE" GOMODCACHE="$RUN_GOMODCACHE" GOPATH="$RUN_GOPATH" \
    go test -p 1 ./internal/orchestrator -run "^(${COLLISION_RUN_PATTERN})$" -count=1 -v
) >"$COLLISION_TEST_LOG" 2>&1 || COLLISION_TEST_STATUS=$?
cat -- "$COLLISION_TEST_LOG"
for name in "${COLLISION_TEST_NAMES[@]}"; do
  if ! grep -Fq "=== RUN   ${name}" "$COLLISION_TEST_LOG"; then
    echo "ERROR: go test did not run expected collision naming test: $name (zero-match guard)." >&2
    exit 1
  fi
done
if [ "$COLLISION_TEST_STATUS" -ne 0 ]; then
  echo "ERROR: collision naming go test failed with exit code ${COLLISION_TEST_STATUS}." >&2
  exit 1
fi

echo "Copying collision API regression test into staged cmd (no overwrite)..."
if [ ! -f "$COLLISION_API_TEST" ]; then
  echo "ERROR: collision API test source missing: $COLLISION_API_TEST" >&2
  exit 1
fi
if [ -e "$COLLISION_API_TEST_DEST" ]; then
  echo "ERROR: refusing to overwrite staged collision API test: $COLLISION_API_TEST_DEST" >&2
  exit 1
fi
cp -- "$COLLISION_API_TEST" "$COLLISION_API_TEST_DEST"
if ! cmp -s "$COLLISION_API_TEST" "$COLLISION_API_TEST_DEST"; then
  echo "ERROR: staged collision API test differs from source: $COLLISION_API_TEST_DEST" >&2
  exit 1
fi
COLLISION_API_RUN_PATTERN=""
for name in "${COLLISION_API_TEST_NAMES[@]}"; do
  if ! grep -Fq "func ${name}(t *testing.T)" "$COLLISION_API_TEST_DEST"; then
    echo "ERROR: staged collision API test lacks expected test: $name" >&2
    exit 1
  fi
  if [ -z "$COLLISION_API_RUN_PATTERN" ]; then
    COLLISION_API_RUN_PATTERN="$name"
  else
    COLLISION_API_RUN_PATTERN="${COLLISION_API_RUN_PATTERN}|${name}"
  fi
done

echo "Running collision API regression tests (fail closed)..."
COLLISION_API_TEST_STATUS=0
(
  cd "$SRC_DIR"
  CGO_ENABLED=0 GOTOOLCHAIN=local GOMAXPROCS=2 GOMEMLIMIT=2GiB GOFLAGS=-trimpath \
    TMPDIR="$RUN_TMP" TMP="$RUN_TMP" TEMP="$RUN_TMP" GOTMPDIR="$RUN_GOTMP" \
    GOCACHE="$RUN_GOCACHE" GOMODCACHE="$RUN_GOMODCACHE" GOPATH="$RUN_GOPATH" \
    go test -p 1 ./cmd -run "^(${COLLISION_API_RUN_PATTERN})$" -count=1 -v
) >"$COLLISION_API_TEST_LOG" 2>&1 || COLLISION_API_TEST_STATUS=$?
cat -- "$COLLISION_API_TEST_LOG"
for name in "${COLLISION_API_TEST_NAMES[@]}"; do
  if ! grep -Fq "=== RUN   ${name}" "$COLLISION_API_TEST_LOG"; then
    echo "ERROR: go test did not run expected collision API test: $name (zero-match guard)." >&2
    exit 1
  fi
done
if [ "$COLLISION_API_TEST_STATUS" -ne 0 ]; then
  echo "ERROR: collision API go test failed with exit code ${COLLISION_API_TEST_STATUS}." >&2
  exit 1
fi

state_lock_fail() {
  echo "ERROR: SURGUI_STATE_LOCK_TEST_FAIL enum=$1" >&2
  exit 1
}

echo "Copying store-scoped advisory state lock regression test into staged cmd (no overwrite)..."
if [ ! -f "$STATE_LOCK_TEST" ]; then
  state_lock_fail source_missing
fi
if [ -e "$STATE_LOCK_TEST_DEST" ]; then
  state_lock_fail destination_exists
fi
if ! cp -- "$STATE_LOCK_TEST" "$STATE_LOCK_TEST_DEST" 2>/dev/null; then
  state_lock_fail staging_copy_failed
fi
if ! cmp -s "$STATE_LOCK_TEST" "$STATE_LOCK_TEST_DEST"; then
  state_lock_fail staging_copy_mismatch
fi
if [ "${#STATE_LOCK_TEST_NAMES[@]}" -ne 6 ]; then
  state_lock_fail test_count_mismatch
fi
STATE_LOCK_RUN_PATTERN=""
for name in "${STATE_LOCK_TEST_NAMES[@]}"; do
  if ! grep -Fq "func ${name}(t *testing.T)" "$STATE_LOCK_TEST_DEST" 2>/dev/null; then
    state_lock_fail expected_test_missing
  fi
  if [ -z "$STATE_LOCK_RUN_PATTERN" ]; then
    STATE_LOCK_RUN_PATTERN="$name"
  else
    STATE_LOCK_RUN_PATTERN="${STATE_LOCK_RUN_PATTERN}|${name}"
  fi
done

echo "Compiling store-scoped advisory state lock test binary (private staged executable; Actions job timeout is outer fallback)..."
STATE_LOCK_COMPILE_STATUS=0
(
  set -e
  cd "$SRC_DIR"
  umask 077
  env -i "${STATE_LOCK_CLEAN_ENV[@]}" \
    go test -c -o "$STATE_LOCK_TEST_BIN" ./cmd
) >/dev/null 2>&1 || STATE_LOCK_COMPILE_STATUS=$?
if [ "$STATE_LOCK_COMPILE_STATUS" -ne 0 ]; then
  state_lock_fail compile_failed
fi
if [ ! -f "$STATE_LOCK_TEST_BIN" ] || [ ! -x "$STATE_LOCK_TEST_BIN" ]; then
  state_lock_fail compile_missing
fi

echo "Running store-scoped advisory state lock in-process tests (direct test binary, bounded, fail closed)..."
set +e
(
  set -e
  cd "$SRC_DIR"
  env -i "${STATE_LOCK_CLEAN_ENV[@]}" \
    timeout --kill-after=5s 240s "$STATE_LOCK_TEST_BIN" \
      -test.run "^(${STATE_LOCK_RUN_PATTERN})$" -test.v -test.count=1 -test.timeout=180s
) 2>&1 | {
  set -e
  umask 077
  head -c "$((STATE_LOCK_TEST_LOG_CAP + 1))" > "$STATE_LOCK_TEST_LOG"
  cat > /dev/null
}
PIPE_STATUS=("${PIPESTATUS[@]}")
set -e
STATE_LOCK_TEST_STATUS="${PIPE_STATUS[0]:-1}"
STATE_LOCK_CAPTURE_STATUS="${PIPE_STATUS[1]:-1}"
if [ "$STATE_LOCK_CAPTURE_STATUS" -ne 0 ]; then
  state_lock_fail capture_failed
fi
if [ ! -f "$STATE_LOCK_TEST_LOG" ]; then
  state_lock_fail capture_missing
fi
LOG_BYTES="$(wc -c < "$STATE_LOCK_TEST_LOG")"
if [ "$LOG_BYTES" -gt "$STATE_LOCK_TEST_LOG_CAP" ]; then
  state_lock_fail log_cap_exceeded
fi
if [ "$STATE_LOCK_TEST_STATUS" -eq 124 ] || [ "$STATE_LOCK_TEST_STATUS" -eq 137 ]; then
  state_lock_fail timeout
fi
if grep -Eq -- '^[[:space:]]*--- SKIP:' "$STATE_LOCK_TEST_LOG" 2>/dev/null; then
  state_lock_fail skipped
fi
if [ "$STATE_LOCK_TEST_STATUS" -ne 0 ]; then
  state_lock_fail test_failed
fi
TOTAL_RUN_COUNT="$(grep -Ec -- '^=== RUN   ' "$STATE_LOCK_TEST_LOG" 2>/dev/null || true)"
if [ "${TOTAL_RUN_COUNT:-0}" -ne 6 ]; then
  state_lock_fail run_mismatch
fi
TOTAL_PASS_COUNT="$(grep -Ec -- '^--- PASS: ' "$STATE_LOCK_TEST_LOG" 2>/dev/null || true)"
if [ "${TOTAL_PASS_COUNT:-0}" -ne 6 ]; then
  state_lock_fail pass_mismatch
fi
for name in "${STATE_LOCK_TEST_NAMES[@]}"; do
  RUN_COUNT="$(grep -Fxc -- "=== RUN   ${name}" "$STATE_LOCK_TEST_LOG" 2>/dev/null || true)"
  PASS_COUNT="$(grep -Ec -- "^--- PASS: ${name} \\([0-9]+\\.[0-9]+s\\)$" "$STATE_LOCK_TEST_LOG" 2>/dev/null || true)"
  if [ "${RUN_COUNT:-0}" -ne 1 ]; then
    state_lock_fail run_mismatch
  fi
  if [ "${PASS_COUNT:-0}" -ne 1 ]; then
    state_lock_fail pass_mismatch
  fi
done
if ! grep -Fxq -- 'PASS' "$STATE_LOCK_TEST_LOG" 2>/dev/null; then
  state_lock_fail summary_missing
fi
for name in "${STATE_LOCK_TEST_NAMES[@]}"; do
  printf 'SURGUI_STATE_LOCK_TEST platform=linux mode=in_process_only name=%s run=RUN pass=PASS skip=NONE\n' "$name"
done
printf 'SURGUI_STATE_LOCK_TEST_UNVERIFIED platform=linux scope=in_process_only real_cross_process_ownership=UNVERIFIED actual_tui_restart=UNVERIFIED compile_process_tree_teardown=NOT_INDEPENDENTLY_VERIFIED compile_outer_fallback=actions_job_timeout full_safety_pass=NO reason=real_process_fixture_excluded\n'

echo "Verifying scheduler filename resolution test is present..."
SCHEDULER_FILENAME_TEST="$SRC_DIR/internal/scheduler/filename_test.go"
if [ ! -f "$SCHEDULER_FILENAME_TEST" ]; then
  echo "ERROR: scheduler filename test source missing: $SCHEDULER_FILENAME_TEST" >&2
  exit 1
fi
SCHEDULER_RUN_PATTERN=""
for name in "${SCHEDULER_TEST_NAMES[@]}"; do
  if ! grep -Fq "func ${name}(t *testing.T)" "$SCHEDULER_FILENAME_TEST"; then
    echo "ERROR: scheduler filename test lacks expected test: $name" >&2
    exit 1
  fi
  if [ -z "$SCHEDULER_RUN_PATTERN" ]; then
    SCHEDULER_RUN_PATTERN="$name"
  else
    SCHEDULER_RUN_PATTERN="${SCHEDULER_RUN_PATTERN}|${name}"
  fi
done

echo "Running scheduler filename resolution regression tests (fail closed)..."
SCHEDULER_TEST_STATUS=0
(
  cd "$SRC_DIR"
  CGO_ENABLED=0 GOTOOLCHAIN=local GOMAXPROCS=2 GOMEMLIMIT=2GiB GOFLAGS=-trimpath \
    TMPDIR="$RUN_TMP" TMP="$RUN_TMP" TEMP="$RUN_TMP" GOTMPDIR="$RUN_GOTMP" \
    GOCACHE="$RUN_GOCACHE" GOMODCACHE="$RUN_GOMODCACHE" GOPATH="$RUN_GOPATH" \
    go test -p 1 ./internal/scheduler -run "^(${SCHEDULER_RUN_PATTERN})$" -count=1 -v
) >"$SCHEDULER_TEST_LOG" 2>&1 || SCHEDULER_TEST_STATUS=$?
cat -- "$SCHEDULER_TEST_LOG"
for name in "${SCHEDULER_TEST_NAMES[@]}"; do
  if ! grep -Fq "=== RUN   ${name}" "$SCHEDULER_TEST_LOG"; then
    echo "ERROR: go test did not run expected scheduler filename test: $name (zero-match guard)." >&2
    exit 1
  fi
done
if [ "$SCHEDULER_TEST_STATUS" -ne 0 ]; then
  echo "ERROR: scheduler filename go test failed with exit code ${SCHEDULER_TEST_STATUS}." >&2
  exit 1
fi

echo "Compiling Surge for linux/amd64 (reproducible flags)..."
(
  cd "$SRC_DIR"
  CGO_ENABLED=0 GOTOOLCHAIN=local GOMAXPROCS=2 GOMEMLIMIT=2GiB GOFLAGS=-trimpath GOOS=linux GOARCH=amd64 \
    TMPDIR="$RUN_TMP" TMP="$RUN_TMP" TEMP="$RUN_TMP" GOTMPDIR="$RUN_GOTMP" \
    GOCACHE="$RUN_GOCACHE" GOMODCACHE="$RUN_GOMODCACHE" GOPATH="$RUN_GOPATH" \
    go build -trimpath -ldflags="-s -w" -o "$OUT" .
)

chmod 0755 "$OUT"

echo "Checking Tauri resource destination and executability..."
test -f "$OUT"
test -x "$OUT"
test -f "$REPO_ROOT/src-tauri/resources/Surge-LICENSE"
ls -l "$OUT" "$REPO_ROOT/src-tauri/resources/Surge-LICENSE"

echo "OK: staged Tauri resource: src-tauri/resources/surge-x86_64-unknown-linux-gnu"
