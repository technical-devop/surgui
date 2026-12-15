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
#   present (TLS-only, env-configured, no token persistence) and the managed
#   tests are present; then the relevant Go tests run. Any failure aborts.
# - Each required conditional record removal test runs in its own bounded
#   `go test` OS process (exact anchored -run name, -count=1, -timeout) with a
#   separate captured log. If a test times out or leaves a background
#   goroutine/worker running, that child process exit terminates it and it
#   cannot share global store state with the next test. All per-test outcomes
#   are checked and aggregated (exit, exact PASS, no SKIP, no zero-match) and
#   any failure aborts the build. Conditional test files/logs stay inside the
#   disposable per-run staging directory; no host-local files are written.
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
OUT="$REPO_ROOT/src-tauri/resources/surge-x86_64-unknown-linux-gnu"
UPSTREAM_LICENSE_NAME="LICENSE"
COLLISION_TEST="$REPO_ROOT/third-party/surge/collision-naming_test.go"
COLLISION_API_TEST="$REPO_ROOT/third-party/surge/collision-api_test.go"
CONDITIONAL_REMOVE_TEST="$REPO_ROOT/third-party/surge/conditional-remove-api_test.go"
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
CONDITIONAL_REMOVE_TEST_NAMES=(
  "TestSurguiConditionalRemoveSnapshotContractAndAuth"
  "TestSurguiConditionalRemoveCapabilityAdvertised"
  "TestSurguiConditionalRemoveAcknowledgedRecordOnly"
  "TestSurguiConditionalRemoveStaleTokenAfterIDReplacement"
  "TestSurguiConditionalRemoveUnsupportedStatusesFailClosed"
  "TestSurguiConditionalRemoveBusyCompletedFailsClosed"
  "TestSurguiConditionalRemoveValidationLengthsAndRedaction"
  "TestSurguiConditionalRemoveExistingDeleteRemains"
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
CONDITIONAL_REMOVE_TEST_DEST="$SRC_DIR/cmd/conditional-remove-api_test.go"
RUN_TMP="$RUN_DIR/sandbox-tmp"
RUN_GOTMP="$RUN_DIR/gotmp"
RUN_GOCACHE="$RUN_DIR/gocache"
RUN_GOMODCACHE="$RUN_DIR/gomodcache"
RUN_GOPATH="$RUN_DIR/gopath"
COLLISION_TEST_LOG="$RUN_DIR/collision-naming-test.log"
COLLISION_API_TEST_LOG="$RUN_DIR/collision-api-test.log"
CONDITIONAL_REMOVE_LOG_DIR="$RUN_DIR/conditional-remove-api-test-logs"
CONDITIONAL_REMOVE_COMPILE_LOG="$CONDITIONAL_REMOVE_LOG_DIR/compile.log"
CONDITIONAL_REMOVE_TEST_BIN="$RUN_DIR/conditional-remove-api.test"
CONDITIONAL_REMOVE_TEST_TIMEOUT="120s"
SCHEDULER_TEST_LOG="$RUN_DIR/scheduler-filename-test.log"

# Never overwrite preexisting data: every per-run path must be absent
# (mktemp guarantees a fresh $RUN_DIR, so presence means a bug or collision).
for p in "$ARCHIVE" "$SRC_PARENT" "$SRC_DIR" "$COLLISION_TEST_DEST" "$COLLISION_API_TEST_DEST" "$CONDITIONAL_REMOVE_TEST_DEST" "$RUN_TMP" "$RUN_GOTMP" "$RUN_GOCACHE" "$RUN_GOMODCACHE" "$RUN_GOPATH" "$COLLISION_TEST_LOG" "$COLLISION_API_TEST_LOG" "$CONDITIONAL_REMOVE_LOG_DIR" "$CONDITIONAL_REMOVE_COMPILE_LOG" "$CONDITIONAL_REMOVE_TEST_BIN" "$SCHEDULER_TEST_LOG"; do
  case "$p" in
    "$RUN_DIR"/*) ;;
    *) echo "ERROR: per-run path escaped confinement: $p" >&2; exit 1 ;;
  esac
  if [ -e "$p" ]; then
    echo "ERROR: refusing to overwrite preexisting path: $p" >&2
    exit 1
  fi
done

mkdir -p "$SRC_PARENT" "$RUN_TMP" "$RUN_GOTMP" "$RUN_GOCACHE" "$RUN_GOMODCACHE" "$RUN_GOPATH" "$CONDITIONAL_REMOVE_LOG_DIR"
# Confine child-process temp (curl/tar/sha256sum) to the per-run dir.
export TMPDIR="$RUN_TMP" TMP="$RUN_TMP" TEMP="$RUN_TMP" GOTMPDIR="$RUN_GOTMP"
# Confine Go caches to the per-run dir so no host default cache is touched.
export GOCACHE="$RUN_GOCACHE" GOMODCACHE="$RUN_GOMODCACHE" GOPATH="$RUN_GOPATH"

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
for patch_file in "$PATCH" "$PATCH_COLLISION" "$PATCH_REPLACE" "$PATCH_PROMPT"; do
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

echo "Checking gofmt on patched files..."
GOFMT_OUT=""
GOFMT_STATUS=0
GOFMT_OUT="$(gofmt -l "$HTTP_SERVER_GO" "$CMD_TEST_GO" "$SETTINGS_GO")" || GOFMT_STATUS=$?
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

echo "Copying conditional record removal API test into staged cmd (no overwrite)..."
if [ ! -f "$CONDITIONAL_REMOVE_TEST" ]; then
  echo "ERROR: conditional record removal API test source missing: $CONDITIONAL_REMOVE_TEST" >&2
  exit 1
fi
if [ -e "$CONDITIONAL_REMOVE_TEST_DEST" ]; then
  echo "ERROR: refusing to overwrite staged conditional record removal API test: $CONDITIONAL_REMOVE_TEST_DEST" >&2
  exit 1
fi
cp -- "$CONDITIONAL_REMOVE_TEST" "$CONDITIONAL_REMOVE_TEST_DEST"
if ! cmp -s "$CONDITIONAL_REMOVE_TEST" "$CONDITIONAL_REMOVE_TEST_DEST"; then
  echo "ERROR: staged conditional record removal API test differs from source: $CONDITIONAL_REMOVE_TEST_DEST" >&2
  exit 1
fi
for name in "${CONDITIONAL_REMOVE_TEST_NAMES[@]}"; do
  if [[ ! "$name" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]]; then
    echo "ERROR: unsafe conditional record removal test name: $name" >&2
    exit 1
  fi
  if ! grep -Fq "func ${name}(t *testing.T)" "$CONDITIONAL_REMOVE_TEST_DEST"; then
    echo "ERROR: staged conditional record removal API test lacks expected test: $name" >&2
    exit 1
  fi
done

echo "Compiling conditional record removal API test package (fail closed)..."
CONDITIONAL_REMOVE_COMPILE_STATUS=0
(
  cd "$SRC_DIR"
  CGO_ENABLED=0 GOTOOLCHAIN=local GOMAXPROCS=2 GOMEMLIMIT=2GiB GOFLAGS=-trimpath \
    TMPDIR="$RUN_TMP" TMP="$RUN_TMP" TEMP="$RUN_TMP" GOTMPDIR="$RUN_GOTMP" \
    GOCACHE="$RUN_GOCACHE" GOMODCACHE="$RUN_GOMODCACHE" GOPATH="$RUN_GOPATH" \
    go test -p 1 -c -o "$CONDITIONAL_REMOVE_TEST_BIN" ./cmd
) >"$CONDITIONAL_REMOVE_COMPILE_LOG" 2>&1 || CONDITIONAL_REMOVE_COMPILE_STATUS=$?
cat -- "$CONDITIONAL_REMOVE_COMPILE_LOG"
if [ "$CONDITIONAL_REMOVE_COMPILE_STATUS" -ne 0 ]; then
  echo "ERROR: conditional record removal API test compile failed with exit code ${CONDITIONAL_REMOVE_COMPILE_STATUS}." >&2
  exit 1
fi

echo "Running conditional record removal API regression tests (isolated process per exact test, fail closed)..."
CONDITIONAL_REMOVE_TEST_FAILURES=0
CONDITIONAL_REMOVE_FAILED_NAMES=()
for name in "${CONDITIONAL_REMOVE_TEST_NAMES[@]}"; do
  if [[ ! "$name" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]]; then
    echo "ERROR: unsafe conditional record removal test name: $name" >&2
    exit 1
  fi
  conditional_log="$CONDITIONAL_REMOVE_LOG_DIR/${name}.log"
  case "$conditional_log" in
    "$RUN_DIR"/*) ;;
    *) echo "ERROR: conditional test log path escaped per-run confinement: $conditional_log" >&2; exit 1 ;;
  esac
  if [ -e "$conditional_log" ]; then
    echo "ERROR: refusing to overwrite preexisting conditional test log: $conditional_log" >&2
    exit 1
  fi
  echo "Running conditional record removal test in isolated OS process: ${name}"
  conditional_status=0
  (
    cd "$SRC_DIR"
    CGO_ENABLED=0 GOTOOLCHAIN=local GOMAXPROCS=2 GOMEMLIMIT=2GiB GOFLAGS=-trimpath \
      TMPDIR="$RUN_TMP" TMP="$RUN_TMP" TEMP="$RUN_TMP" GOTMPDIR="$RUN_GOTMP" \
      GOCACHE="$RUN_GOCACHE" GOMODCACHE="$RUN_GOMODCACHE" GOPATH="$RUN_GOPATH" \
      go test -p 1 ./cmd -run "^${name}$" -count=1 -timeout="${CONDITIONAL_REMOVE_TEST_TIMEOUT}" -v
  ) >"$conditional_log" 2>&1 || conditional_status=$?
  cat -- "$conditional_log"
  conditional_problems=()
  if [ "$conditional_status" -ne 0 ]; then
    conditional_problems+=("go test exited with code ${conditional_status}")
  fi
  if grep -Eq '^[[:space:]]*--- SKIP:' "$conditional_log"; then
    conditional_problems+=("log contains SKIP")
  fi
  if ! grep -Fxq -- "=== RUN   ${name}" "$conditional_log"; then
    conditional_problems+=("did not run expected test (no match)")
  fi
  if ! grep -Eq "^--- PASS: ${name} " "$conditional_log"; then
    conditional_problems+=("did not report exact top-level PASS")
  fi
  if [ "${#conditional_problems[@]}" -ne 0 ]; then
    echo "ERROR: conditional record removal test ${name} failed checks: ${conditional_problems[*]}." >&2
    CONDITIONAL_REMOVE_TEST_FAILURES=$((CONDITIONAL_REMOVE_TEST_FAILURES + 1))
    CONDITIONAL_REMOVE_FAILED_NAMES+=("$name")
  fi
done
if [ "$CONDITIONAL_REMOVE_TEST_FAILURES" -ne 0 ]; then
  echo "ERROR: conditional record removal API tests failed (${CONDITIONAL_REMOVE_TEST_FAILURES}/${#CONDITIONAL_REMOVE_TEST_NAMES[@]}): ${CONDITIONAL_REMOVE_FAILED_NAMES[*]}. Refusing to build." >&2
  exit 1
fi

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
