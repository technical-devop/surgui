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
#   CI secrets); raw output is never emitted or uploaded. Every Go test,
#   state-lock compile/test-binary, and final build process runs in its own
#   session under a per-process wall-clock deadline with process-group
#   timeout/kill teardown and strictly capped private capture (cap+1 read,
#   fail closed above cap) with fixed failure enums. The subprocess fixture is
#   retained in the test file but excluded from build gates. Linux keeps its
#   existing canonical/symlink in-process state-lock coverage. Real
#   cross-process ownership and actual TUI restart are UNVERIFIED, not a full
#   safety pass.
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
PATCH_ATTEMPT="$REPO_ROOT/third-party/surge/surge-attempt-lifecycle.patch"
OUT="$REPO_ROOT/src-tauri/resources/surge-x86_64-unknown-linux-gnu"
UPSTREAM_LICENSE_NAME="LICENSE"
COLLISION_TEST="$REPO_ROOT/third-party/surge/collision-naming_test.go"
COLLISION_API_TEST="$REPO_ROOT/third-party/surge/collision-api_test.go"
STATE_LOCK_TEST="$REPO_ROOT/third-party/surge/state_lock_test.go"
COLLISION_CHECKED_IN_SOURCES=(
  "$COLLISION_TEST"
  "$COLLISION_API_TEST"
  "$STATE_LOCK_TEST"
  "$REPO_ROOT/third-party/surge/windows-startup-diagnostic_test.go"
)
# Fixed compile-time literal allowlist of public repository/upstream Go source
# basenames for CI-only collision compile diagnostics. Any other compiler path
# basename is reported as OTHER so arbitrary basenames cannot leak.
COLLISION_DIAG_ALLOWED_BASENAMES=(
  "collision-naming_test.go"
  "collision-api_test.go"
  "events.go"
  "manager.go"
  "pause_resume.go"
  "attempt_lifecycle.go"
  "attempt_identity.go"
  "scheduler.go"
  "db.go"
  "state.go"
  "models.go"
  "errors.go"
  "event_bus.go"
  "artifact.go"
  "cmd_test.go"
  "collision_prompt.go"
  "duplicate.go"
  "fetch_session.go"
  "file_utils.go"
  "filename_test.go"
  "http_api.go"
  "interface.go"
  "local_service.go"
  "local_service_test.go"
  "manager_test.go"
  "removal_publication_test.go"
  "replacement_recovery.go"
  "replacement_recovery_open_unix.go"
  "replacement_recovery_open_windows.go"
  "replacement_recovery_perms_unix.go"
  "replacement_recovery_perms_windows.go"
  "replacement_working_open_unix.go"
  "replacement_working_open_windows.go"
  "restart_handoff_unix.go"
  "restart_handoff_windows.go"
  "resume_concurrency_test.go"
  "resume_publication_test.go"
  "rm.go"
  "root.go"
  "root_downloads.go"
  "root_http_server.go"
  "root_startup.go"
  "server.go"
  "settings.go"
  "shutdown.go"
  "state_lock_test.go"
  "state_ownership.go"
  "state_store_lock.go"
  "state_store_lock_unix.go"
  "state_store_lock_windows.go"
  "state_test.go"
  "sync_dir_unix.go"
  "sync_dir_windows.go"
  "windows-startup-diagnostic_test.go"
)
# CI-only compile diagnostics opt-in: requires BOTH the explicit workflow flag
# SURGUI_CI_COLLISION_COMPILE_DIAGNOSTIC=1 (set solely by the Linux workflow
# build step) AND GITHUB_ACTIONS=true (set by the runner). Otherwise all
# diagnostics are skipped and the normal fail-closed gates are unchanged.
COLLISION_COMPILE_DIAGNOSTIC_ENABLED=false
if [ "${GITHUB_ACTIONS:-}" = "true" ] && [ "${SURGUI_CI_COLLISION_COMPILE_DIAGNOSTIC:-}" = "1" ]; then
  COLLISION_COMPILE_DIAGNOSTIC_ENABLED=true
fi
# CI-only collision failed-test diagnostics opt-in: requires BOTH the explicit
# workflow flag SURGUI_CI_COLLISION_FAILED_TEST_DIAGNOSTIC=1 AND
# GITHUB_ACTIONS=true. Otherwise failed-test names are not emitted.
COLLISION_FAILED_TEST_DIAGNOSTIC_ENABLED=false
if [ "${GITHUB_ACTIONS:-}" = "true" ] && [ "${SURGUI_CI_COLLISION_FAILED_TEST_DIAGNOSTIC:-}" = "1" ]; then
  COLLISION_FAILED_TEST_DIAGNOSTIC_ENABLED=true
fi
ADMISSION_COMMIT_FAILED_TEST_DIAGNOSTIC_ENABLED=false
if [ "${GITHUB_ACTIONS:-}" = "true" ]; then
  ADMISSION_COMMIT_FAILED_TEST_DIAGNOSTIC_ENABLED=true
fi
# CI-only startup TUI location diagnostics opt-in: requires GITHUB_ACTIONS=true
# (set by the runner). Without it no SURGUI_TUI_LINE record is emitted and the
# normal fail-closed gates are unchanged. Records are bounded numeric locations
# only: no raw source, paths, messages, or identifiers are ever printed.
STARTUP_TUI_LINE_DIAGNOSTIC_ENABLED=false
if [ "${GITHUB_ACTIONS:-}" = "true" ]; then
  STARTUP_TUI_LINE_DIAGNOSTIC_ENABLED=true
fi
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
  "TestSurguiAdmissionErrorCorrelation"
  "TestSurguiAdmissionRealLifecycleCorrelation"
  "TestSurguiAdmissionBatchNoFabricatedHistory"
  "TestSurguiAdmissionBatchStopsAfterAmbiguousItem"
  "TestSurguiAdmissionMixedBatchRealLifecycle"
  "TestSurguiAdmissionBatchPriorResultsPrivacy"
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
  "TestSurguiAttemptSameURLUniqueIDsAndSafeRemoval"
  "TestSurguiAttemptEnqueueIntentFailureAPIRedaction"
  "TestSurguiAttemptRetirementFenceAndNewerArtifactProtection"
  "TestSurguiAttemptLegacyRestartAndSafeRemoval"
  "TestSurguiAttemptDefaultFinalizationRejectsLateDestinationAndRetainsFiles"
  "TestSurguiAttemptPurgeFailsClosedWithoutDeleting"
  "TestSurguiAttemptRecordRemovalHelpRetainsIncompleteFile"
  "TestSurguiAttemptStartupIntegrityRetainsRemovedWorkingFileBesideActive"
  "TestSurguiAttemptStartupIntegrityDefersManagedCleanup"
  "TestSurguiRecordRetirementHTTPConditionalPreservesFilesAndRejectsReplacement"
  "TestSurguiRecordRetirementHTTPUnsupportedPendingAndMissingFailClosed"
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
  "TestSurguiAttemptActiveCancelSettlesAndSuppressesRetry"
  "TestSurguiAttemptRemovalRetainsFilesAndRetriesFailedDelete"
  "TestSurguiAttemptResumeDeleteSerialized"
  "TestSurguiAttemptEnqueueIDRecheckUnderAuthority"
  "TestSurguiAttemptStaleAdmissionStateFencesEnqueueID"
  "TestSurguiAttemptPostReservationUnavailableRetainsSubstitutedReservation"
  "TestSurguiAttemptAdmissionStateCheckPreservesInjectedSentinel"
  "TestSurguiAttemptAdmissionStateCheckErrorSanitized"
  "TestSurguiAttemptEnqueueIntentFailureAbortsBeforeMetadata"
  "TestSurguiAttemptCommitUncertainPreservesState"
  "TestSurguiAttemptUnsupportedMasterPreservesHistoryAndRejectsAdmission"
  "TestSurguiAttemptRemovalUnconfirmedWhenBusUnavailable"
  "TestSurguiAttemptPendingTombstoneRestartRecovery"
  "TestSurguiAttemptStaleRemovalRejectedAcrossRestart"
  "TestSurguiAttemptRetryPublishHeldCancelWaitsForSettlement"
  "TestSurguiAttemptDurabilityReplayRequiresDirectorySync"
  "TestSurguiAttemptDetailOnlyRemovalRetiresMetadata"
  "TestSurguiAttemptQueuedCancelSettlesWithoutWorker"
  "TestSurguiAttemptHeldRetryQueuedPauseCancel"
  "TestSurguiAttemptEventOrderingTerminalAware"
  "TestSurguiAttemptRetiredShortcutRequiresDurableDirectorySync"
  "TestSurguiAttemptMetadataWriteUncertainPreservesBothCopies"
  "TestSurguiAttemptEventOrderingFastCompletionAndPauseCancel"
  "TestSurguiAttemptResumeRejectsUnreadableOrCorruptDetail"
  "TestSurguiAttemptHeldQueuedPublicationCancelRetainsFiles"
  "TestSurguiAttemptResumeAdmissionGuardMarked"
  "TestSurguiAttemptResumeAdmissionGuardUnmarked"
  "TestSurguiAttemptResumeBatchAdmissionGuard"
  "TestSurguiAttemptConditionalRetirementTOCTOURetainsReplacement"
)
ATTEMPT_API_TEST_NAMES=(
  "TestSurguiAttemptSameURLUniqueIDsAndSafeRemoval"
  "TestSurguiAttemptEnqueueIntentFailureAPIRedaction"
  "TestSurguiAttemptRetirementFenceAndNewerArtifactProtection"
  "TestSurguiAttemptLegacyRestartAndSafeRemoval"
  "TestSurguiAttemptDefaultFinalizationRejectsLateDestinationAndRetainsFiles"
  "TestSurguiAttemptPurgeFailsClosedWithoutDeleting"
  "TestSurguiAttemptRecordRemovalHelpRetainsIncompleteFile"
  "TestSurguiAttemptStartupIntegrityRetainsRemovedWorkingFileBesideActive"
  "TestSurguiAttemptStartupIntegrityDefersManagedCleanup"
  "TestSurguiRecordRetirementHTTPConditionalPreservesFilesAndRejectsReplacement"
  "TestSurguiRecordRetirementHTTPUnsupportedPendingAndMissingFailClosed"
)
ATTEMPT_ORCH_TEST_NAMES=(
  "TestSurguiAttemptActiveCancelSettlesAndSuppressesRetry"
  "TestSurguiAttemptRemovalRetainsFilesAndRetriesFailedDelete"
  "TestSurguiAttemptResumeDeleteSerialized"
  "TestSurguiAttemptEnqueueIDRecheckUnderAuthority"
  "TestSurguiAttemptStaleAdmissionStateFencesEnqueueID"
  "TestSurguiAttemptPostReservationUnavailableRetainsSubstitutedReservation"
  "TestSurguiAttemptAdmissionStateCheckPreservesInjectedSentinel"
  "TestSurguiAttemptAdmissionStateCheckErrorSanitized"
  "TestSurguiAttemptEnqueueIntentFailureAbortsBeforeMetadata"
  "TestSurguiAttemptCommitUncertainPreservesState"
  "TestSurguiAttemptUnsupportedMasterPreservesHistoryAndRejectsAdmission"
  "TestSurguiAttemptRemovalUnconfirmedWhenBusUnavailable"
  "TestSurguiAttemptPendingTombstoneRestartRecovery"
  "TestSurguiAttemptStaleRemovalRejectedAcrossRestart"
  "TestSurguiAttemptRetryPublishHeldCancelWaitsForSettlement"
  "TestSurguiAttemptDurabilityReplayRequiresDirectorySync"
  "TestSurguiAttemptDetailOnlyRemovalRetiresMetadata"
  "TestSurguiAttemptQueuedCancelSettlesWithoutWorker"
  "TestSurguiAttemptHeldRetryQueuedPauseCancel"
  "TestSurguiAttemptEventOrderingTerminalAware"
  "TestSurguiAttemptRetiredShortcutRequiresDurableDirectorySync"
  "TestSurguiAttemptMetadataWriteUncertainPreservesBothCopies"
  "TestSurguiAttemptEventOrderingFastCompletionAndPauseCancel"
  "TestSurguiAttemptResumeRejectsUnreadableOrCorruptDetail"
  "TestSurguiAttemptHeldQueuedPublicationCancelRetainsFiles"
  "TestSurguiAttemptResumeAdmissionGuardMarked"
  "TestSurguiAttemptResumeAdmissionGuardUnmarked"
  "TestSurguiAttemptResumeBatchAdmissionGuard"
  "TestSurguiAttemptConditionalRetirementTOCTOURetainsReplacement"
)
ADMISSION_COMMIT_TEST_NAMES=(
  "TestAdmissionRecoverySnapshotCases"
  "TestAdmissionRecoverySnapshotSyncFailureAndLock"
  "TestAdmissionCommitDurableBeginCommit"
  "TestAdmissionCommitInjectedPreRenameErrorPreservesOldState"
  "TestAdmissionCommitInjectedPostRenameSyncUncertainty"
  "TestAdmissionStateConfirmsRegistryDirectorySync"
  "TestAdmissionCommitRejectsSymlinkAndSpecialRegistryPaths"
  "TestAdmissionCommitRejectsCorruptOrUnsupportedRegistry"
  "TestAdmissionCommitPreservesUnrelatedEntriesLegacyAndFiles"
  "TestAdmissionManagedRecordSurvivesReopenNormalizationSaveStateAndUpdates"
  "TestAdmissionManagedPreservedBySparseUpsertsAndCategoryMove"
  "TestAdmissionManagedLegacyGobRecordDefaultsFalse"
  "TestStartupCleanupAdmissionGuardDefersMixedRows"
  "TestStartupCleanupCommittedAndLegacyControls"
  "TestStartupCleanupStrictUnsupportedMasterPreserved"
  "TestStartupCleanupAdmissionGuardBoundedNoDeadlock"
  "TestSurguiRecordIncarnationPersistenceAndRestart"
  "TestSurguiRecordRetirementConditionalPreservesFilesAndRejectsReplacement"
  "TestSurguiRecordRetirementConditionalTOCTOU"
  "TestSurguiPendingRetirementRecoveryRejectsReplacementOnRestart"
  "TestSurguiPendingRetirementRecoveryValidMatchAndLegacyUnconditional"
  "TestSurguiPendingRetirementRecoveryCorruptAndOrphanFailClosed"
)
STARTUP_CMD_TEST_NAMES=(
  "TestAdmissionHTTPRouter"
  "TestStartupSelection_AdmissionManagedQueuedPolicy"
  "TestStartupSelection_ExplicitManualResumeIgnoresSetting"
  "TestStartupSelection_AmbiguousEnqueuePostRenameSyncRecoversCommitted"
  "TestStartupSelection_RemoteMixedVersionMissingProvenanceConnects"
)
STARTUP_TUI_TEST_NAMES=(
  "TestTUIStartupSelection_QueuedProvenanceAndSetting"
  "TestTUIStartupSelection_HeldQueuedManualToggle"
  "TestTUIStartupSelection_LocalServiceProvenance"
  "TestTUIStartupSelection_RemoteServiceProvenance"
  "TestTUIStartupSelection_ResyncLiveMappingAndToggle"
  "TestTUIStartupSelection_RealServiceSchedulerMembership"
  "TestTUIStartupSelection_UnknownMembershipNoControl"
  "TestTUIStartupSelection_RealLocalServiceUnknownMembership"
  "TestTUIStartupSelection_RealLocalServiceStoreFailureResync"
  "TestTUIStartupSelection_OldRemoteUnknownMembershipNoControl"
)
STARTUP_TUI_MANDATORY_SUBTESTS=(
  "TestTUIStartupSelection_UnknownMembershipNoControl/managed_setting_on"
  "TestTUIStartupSelection_UnknownMembershipNoControl/managed_setting_off"
  "TestTUIStartupSelection_UnknownMembershipNoControl/legacy_setting_on"
  "TestTUIStartupSelection_UnknownMembershipNoControl/legacy_setting_off"
  "TestTUIStartupSelection_UnknownMembershipNoControl/resync_setting_on"
  "TestTUIStartupSelection_UnknownMembershipNoControl/resync_setting_off"
)
STARTUP_SERVICE_TEST_NAMES=(
  "TestLocalDownloadService_ListMembershipWithoutScheduler"
  "TestLocalDownloadService_ListStoreFailurePreservesErrorIdentity"
  "TestLocalDownloadService_ListStoreFailureRedactsPath"
  "TestLocalDownloadService_ConditionalRetirementPreservesFilesAndRejectsReplacement"
  "TestRemoteDownloadService_RecordRetirementFailClosed"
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
MANAGED_TEST_LOG="$RUN_DIR/managed-test.log"
STATE_LOCK_COMPILE_LOG="$RUN_DIR/state-lock-compile.log"
BUILD_LOG="$RUN_DIR/surge-build.log"
COLLISION_TEST_LOG="$RUN_DIR/collision-naming-test.log"
COLLISION_API_TEST_LOG="$RUN_DIR/collision-api-test.log"
STATE_LOCK_TEST_LOG="$RUN_DIR/state-lock-test.log"
STATE_LOCK_TEST_BIN="$RUN_DIR/cmd-state-lock.test"
SCHEDULER_TEST_LOG="$RUN_DIR/scheduler-filename-test.log"
ADMISSION_COMMIT_TEST_LOG="$RUN_DIR/admission-commit-test.log"
STARTUP_CMD_TEST_LOG="$RUN_DIR/startup-cmd-test.log"
STARTUP_TUI_TEST_LOG="$RUN_DIR/startup-tui-test.log"
STARTUP_SERVICE_TEST_LOG="$RUN_DIR/startup-service-test.log"

# Never overwrite preexisting data: every per-run path must be absent
# (mktemp guarantees a fresh $RUN_DIR, so presence means a bug or collision).
for p in "$ARCHIVE" "$SRC_PARENT" "$SRC_DIR" "$COLLISION_TEST_DEST" "$COLLISION_API_TEST_DEST" "$STATE_LOCK_TEST_DEST" "$RUN_TMP" "$RUN_GOTMP" "$RUN_GOCACHE" "$RUN_GOMODCACHE" "$RUN_GOPATH" "$RUN_USER_HOME" "$RUN_XDG_CONFIG" "$RUN_XDG_STATE" "$RUN_XDG_DATA" "$RUN_XDG_CACHE" "$RUN_XDG_RUNTIME" "$RUN_XDG_CONFIG_DIRS" "$RUN_XDG_DATA_DIRS" "$RUN_APPDATA" "$RUN_LOCALAPPDATA" "$MANAGED_TEST_LOG" "$STATE_LOCK_COMPILE_LOG" "$BUILD_LOG" "$COLLISION_TEST_LOG" "$COLLISION_API_TEST_LOG" "$STATE_LOCK_TEST_LOG" "$STATE_LOCK_TEST_BIN" "$SCHEDULER_TEST_LOG" "$ADMISSION_COMMIT_TEST_LOG" "$STARTUP_CMD_TEST_LOG" "$STARTUP_TUI_TEST_LOG" "$STARTUP_SERVICE_TEST_LOG"; do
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
# Also used by the managed/collision/scheduler test invocations. Go's default
# module proxy/sumdb values apply because those runs may need to populate the
# isolated per-run module cache; no host environment/secrets are inherited.
TEST_CLEAN_ENV=()
for entry in "${STATE_LOCK_CLEAN_ENV[@]}"; do
  case "$entry" in
    GOPROXY=*|GOSUMDB=*) ;;
    *) TEST_CLEAN_ENV+=("$entry") ;;
  esac
done
TEST_CLEAN_ENV+=("LANG=C" "LC_ALL=C")
TEST_LOG_CAP=1048576
TEST_PROCESS_DEADLINE="600s"
STATE_LOCK_COMPILE_DEADLINE="300s"
STATE_LOCK_TEST_DEADLINE="240s"
BUILD_PROCESS_DEADLINE="900s"
BOUNDED_PROCESS_ERROR=""
RUN_BOUNDED_CLEAN_ENV=()
# Run one command in a fresh session with a per-process wall-clock deadline.
# GNU timeout (without --foreground) signals the command process group, and
# --kill-after bounds teardown if a descendant ignores TERM; setsid keeps the
# group isolated from the build script. Output is captured privately with a
# hard byte cap and never emitted raw.
run_clean_bounded_process() {
  local log_path="$1"
  local cap="$2"
  local deadline="$3"
  shift 3
  BOUNDED_PROCESS_ERROR=""
  local -a pipe_status
  set +e
  (
    set -e
    cd "$SRC_DIR"
    umask 077
    exec setsid --wait timeout --kill-after=5s --signal=TERM "$deadline" \
      env -i "${RUN_BOUNDED_CLEAN_ENV[@]}" "$@"
  ) 2>&1 | {
    set -e
    umask 077
    head -c "$((cap + 1))" > "$log_path"
    cat > /dev/null
  }
  pipe_status=("${PIPESTATUS[@]}")
  set -e
  local command_status="${pipe_status[0]:-1}"
  local capture_status="${pipe_status[1]:-1}"
  if [ "$capture_status" -ne 0 ]; then
    BOUNDED_PROCESS_ERROR="capture_failed"
    return 1
  fi
  if [ ! -f "$log_path" ]; then
    BOUNDED_PROCESS_ERROR="log_missing"
    return 1
  fi
  if [ "$(wc -c < "$log_path")" -gt "$cap" ]; then
    BOUNDED_PROCESS_ERROR="log_cap_exceeded"
    return 1
  fi
  if [ "$command_status" -eq 124 ] || [ "$command_status" -eq 137 ]; then
    BOUNDED_PROCESS_ERROR="timeout"
    return 1
  fi
  return "$command_status"
}
run_clean_bounded_test() {
  local log_path="$1"
  shift
  RUN_BOUNDED_CLEAN_ENV=("${TEST_CLEAN_ENV[@]}")
  local test_status=0
  run_clean_bounded_process "$log_path" "$TEST_LOG_CAP" "$TEST_PROCESS_DEADLINE" "$@" || test_status=$?
  if [ -n "$BOUNDED_PROCESS_ERROR" ]; then
    echo "ERROR: bounded test process failure (reason=${BOUNDED_PROCESS_ERROR}; output retained privately)" >&2
    return 1
  fi
  return "$test_status"
}

emit_collision_compile_diagnostic() {
  if [ "$COLLISION_COMPILE_DIAGNOSTIC_ENABLED" != "true" ]; then
    return 0
  fi
  local label="$1"
  local log_path="$2"
  local total=0 emitted=0 suppressed=0 max_errors=64
  local c_undefined=0 c_type=0 c_cannot_use=0 c_missing_import=0 c_syntax=0 c_other=0
  local cat base safe_base allowed_base lnum cnum ident candidate file
  while IFS=$'\t' read -r cat base lnum cnum ident; do
    case "$cat" in
      undefined|type|cannot_use|missing_import|syntax|other) ;;
      *) continue ;;
    esac
    if [ "${#base}" -gt 64 ] || [[ ! "$base" =~ ^[A-Za-z0-9_-][A-Za-z0-9._-]*\.go$ ]]; then
      continue
    fi
    if [[ ! "$lnum" =~ ^[1-9][0-9]{0,5}$ ]] || [[ ! "$cnum" =~ ^[1-9][0-9]{0,5}$ ]]; then
      continue
    fi
    safe_base="OTHER"
    for allowed_base in "${COLLISION_DIAG_ALLOWED_BASENAMES[@]}"; do
      if [ "$base" = "$allowed_base" ]; then
        safe_base="$allowed_base"
        break
      fi
    done
    total=$((total + 1))
    case "$cat" in
      undefined) c_undefined=$((c_undefined + 1)) ;;
      type) c_type=$((c_type + 1)) ;;
      cannot_use) c_cannot_use=$((c_cannot_use + 1)) ;;
      missing_import) c_missing_import=$((c_missing_import + 1)) ;;
      syntax) c_syntax=$((c_syntax + 1)) ;;
      other) c_other=$((c_other + 1)) ;;
    esac
    candidate="$ident"
    ident="NONE"
    if [ "$cat" = "undefined" ] || [ "$cat" = "type" ]; then
      if [ -n "$candidate" ] && [ "$candidate" != "-" ] && [ "${#candidate}" -le 64 ] && [[ "$candidate" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]]; then
        for file in "${COLLISION_CHECKED_IN_SOURCES[@]}"; do
          if [ -f "$file" ] && LC_ALL=C grep -Fqw -- "$candidate" "$file" 2>/dev/null; then
            ident="$candidate"
            break
          fi
        done
      fi
    fi
    if [ "$emitted" -lt "$max_errors" ]; then
      printf 'SURGUI_COLLISION_COMPILE_DIAG label=%s category=%s basename=%s line=%s column=%s identifier=%s\n' \
        "$label" "$cat" "$safe_base" "$lnum" "$cnum" "$ident"
      emitted=$((emitted + 1))
    fi
  done < <(
    LC_ALL=C awk '
      function valid_base(s) {
        return length(s) <= 64 && s ~ /^[A-Za-z0-9_-][A-Za-z0-9._-]*\.go$/
      }
      function valid_ident(s) {
        return length(s) <= 64 && s ~ /^[A-Za-z_][A-Za-z0-9_]*$/
      }
      {
        line = $0
        sub(/\r$/, "", line)
        if (line ~ /^vet: /) line = substr(line, 6)
        if (line !~ /^[^:]+:[0-9]+:[0-9]+: /) next
        p1 = index(line, ":")
        if (p1 <= 1) next
        path = substr(line, 1, p1 - 1)
        rest = substr(line, p1 + 1)
        p2 = index(rest, ":")
        if (p2 <= 1) next
        lnum = substr(rest, 1, p2 - 1)
        rest = substr(rest, p2 + 1)
        p3 = index(rest, ":")
        if (p3 <= 1) next
        cnum = substr(rest, 1, p3 - 1)
        msg = substr(rest, p3 + 1)
        if (substr(msg, 1, 1) == " ") msg = substr(msg, 2)
        if (length(lnum) > 6 || lnum !~ /^[1-9][0-9]*$/) next
        if (length(cnum) > 6 || cnum !~ /^[1-9][0-9]*$/) next
        n = split(path, parts, "/")
        base = parts[n]
        if (!valid_base(base)) next
        cat = "other"
        ident = ""
        if (msg ~ /^undefined: /) {
          cat = "undefined"
          tok = substr(msg, 12)
          sub(/[ \t].*$/, "", tok)
          if (valid_ident(tok)) ident = tok
        } else if (msg ~ /^[A-Za-z_][A-Za-z0-9_]* is not a type/) {
          cat = "type"
          tok = msg
          sub(/ .*$/, "", tok)
          if (valid_ident(tok)) ident = tok
        } else if (msg ~ /^unknown type [A-Za-z_]/) {
          cat = "type"
          tok = substr(msg, 14)
          sub(/[^A-Za-z0-9_].*$/, "", tok)
          if (valid_ident(tok)) ident = tok
        } else if (msg ~ /^cannot use /) {
          cat = "cannot_use"
        } else if (msg ~ /imported and not used/ || msg ~ /no required module provides package/ || msg ~ /missing import/ || msg ~ /cannot find package/ || msg ~ /could not import/ || msg ~ /is not in std/) {
          cat = "missing_import"
        } else if (msg ~ /syntax error/ || msg ~ /^expected / || msg ~ /^unexpected /) {
          cat = "syntax"
        }
        printf "%s\t%s\t%s\t%s\t%s\n", cat, base, lnum, cnum, (ident == "" ? "-" : ident)
      }
    ' "$log_path"
  )
  suppressed=$((total - emitted))
  printf 'SURGUI_COLLISION_COMPILE_DIAG_SUMMARY label=%s errors_total=%d errors_emitted=%d errors_suppressed=%d count_undefined=%d count_type=%d count_cannot_use=%d count_missing_import=%d count_syntax=%d count_other=%d\n' \
    "$label" "$total" "$emitted" "$suppressed" "$c_undefined" "$c_type" "$c_cannot_use" "$c_missing_import" "$c_syntax" "$c_other"
}
emit_collision_compile_diagnostic_before_run() {
  if [ "$COLLISION_COMPILE_DIAGNOSTIC_ENABLED" != "true" ]; then
    return 0
  fi
  local label="$1" status="$2" log_path="$3"
  if [ "$status" -eq 0 ] || [ -n "$BOUNDED_PROCESS_ERROR" ] || [ ! -f "$log_path" ]; then
    return 0
  fi
  if LC_ALL=C grep -Fq '=== RUN   ' "$log_path" 2>/dev/null; then
    return 0
  fi
  emit_collision_compile_diagnostic "$label" "$log_path"
}
emit_collision_failed_test_names() {
  if [ "$COLLISION_FAILED_TEST_DIAGNOSTIC_ENABLED" != "true" ]; then
    return 0
  fi
  local suite="$1"
  local log_path="$2"
  shift 2
  local name failed_count=0
  if [ -f "$log_path" ]; then
    for name in "$@"; do
      if LC_ALL=C grep -Eq -- "^--- FAIL: ${name} \\(" "$log_path" 2>/dev/null; then
        printf 'SURGUI_FAILED_TEST platform=linux suite=%s name=%s\n' "$suite" "$name"
        failed_count=$((failed_count + 1))
      fi
    done
  fi
  printf 'SURGUI_FAILED_TEST_SUMMARY platform=linux suite=%s count=%d\n' "$suite" "$failed_count"
  # These are output-record locations only, not asserted failure locations;
  # matched records may include non-failure logs.
  local line_prefix=""
  case "$suite" in
    collision_naming) line_prefix='collision-naming_test.go:' ;;
    collision_api) line_prefix='collision-api_test.go:' ;;
  esac
  if [ -n "$line_prefix" ] && [ -f "$log_path" ]; then
    LC_ALL=C awk -v suite="$suite" -v line_prefix="$line_prefix" '
      BEGIN { count = 0; emitted = 0 }
      {
        line = $0
        sub(/\r$/, "", line)
        sub(/^[[:space:]]*/, "", line)
        if (substr(line, 1, length(line_prefix)) != line_prefix) next
        rest = substr(line, length(line_prefix) + 1)
        if (rest !~ /^[0-9]+:/) next
        sub(/:.*/, "", rest)
        if (length(rest) < 1 || length(rest) > 6) next
        if (rest in seen) next
        seen[rest] = 1
        count++
        if (emitted < 100) {
          printf "SURGUI_TEST_LINE platform=linux suite=%s line=%s\n", suite, rest
          emitted++
        }
      }
      END {
        printf "SURGUI_TEST_LINE_SUMMARY platform=linux suite=%s count=%d\n", suite, count
      }
    ' "$log_path" 2>/dev/null
  else
    printf 'SURGUI_TEST_LINE_SUMMARY platform=linux suite=%s count=0\n' "$suite"
  fi
}
emit_admission_commit_failed_test_diagnostic() {
  if [ "$ADMISSION_COMMIT_FAILED_TEST_DIAGNOSTIC_ENABLED" != "true" ]; then
    return 0
  fi
  local log_path="$1"
  local name failed_count=0 line_count=0 emitted_lines=0
  local compile_failed=false line_number
  if [ ! -f "$log_path" ] || ! LC_ALL=C grep -Eq -- '^=== RUN   ' "$log_path" 2>/dev/null; then
    compile_failed=true
  fi
  if [ "$compile_failed" = "false" ]; then
    for name in "${ADMISSION_COMMIT_TEST_NAMES[@]}"; do
      if LC_ALL=C grep -Eq -- "^--- FAIL: ${name} \\(" "$log_path" 2>/dev/null; then
        printf 'SURGUI_STORE_FAIL platform=linux name=%s\n' "$name"
        failed_count=$((failed_count + 1))
      fi
    done
  fi
  printf 'SURGUI_STORE_FAIL_SUMMARY platform=linux count=%d\n' "$failed_count"
  if [ "$compile_failed" = "false" ] && [ -f "$ADMISSION_COMMIT_TEST_GO" ] && [ "$ADMISSION_COMMIT_TEST_GO" != "$log_path" ]; then
    while IFS= read -r line_number; do
      case "$line_number" in
        ''|*[!0-9]*|0*) continue ;;
      esac
      if [ "${#line_number}" -gt 6 ]; then
        continue
      fi
      if [ "$emitted_lines" -lt 100 ]; then
        printf 'SURGUI_STORE_LINE platform=linux line=%s\n' "$line_number"
        emitted_lines=$((emitted_lines + 1))
      fi
      line_count=$((line_count + 1))
    done < <(
      LC_ALL=C awk '
        BEGIN { line_prefix = "admission_commit_test.go:"; allowed_count = 0 }
        FNR == NR {
          if ($0 ~ /\.(Fatalf|Fatal|Errorf|Error|Logf|Log)\(/) {
            if (FNR >= 1 && FNR <= 999999) {
              allowed[FNR] = 1
              order[++allowed_count] = FNR
            }
          }
          next
        }
        {
          line = $0
          sub(/\r$/, "", line)
          sub(/^[[:space:]]*/, "", line)
          if (substr(line, 1, length(line_prefix)) != line_prefix) next
          rest = substr(line, length(line_prefix) + 1)
          if (rest !~ /^[0-9]+:/) next
          sub(/:.*/, "", rest)
          if (length(rest) < 1 || length(rest) > 6) next
          if (substr(rest, 1, 1) == "0") next
          if (rest in allowed) seen[rest] = 1
        }
        END {
          for (i = 1; i <= allowed_count; i++) {
            n = order[i]
            canonical = sprintf("%d", n)
            if (canonical in seen) print canonical
          }
        }
      ' "$ADMISSION_COMMIT_TEST_GO" "$log_path" 2>/dev/null
    )
  fi
  printf 'SURGUI_STORE_LINE_SUMMARY platform=linux count=%d\n' "$line_count"
}
# Bounded CI-only startup TUI diagnostic: on a nonzero native exit of the
# startup TUI selection test run, report only numeric source locations from
# the fixed file internal/tui/startup_selection_test.go. The allowlist is
# built independently from that exact source file (lines carrying a
# .Fatal/.Fatalf/.Error/.Errorf marker, or a test-helper caller site:
# newTUIStartupMembershipFixture( / enqueueTUIStartupMembership( / waitStarted( /
# shutdownTUIStartupManagerBounded( / setupTestEnv( - these helpers call
# t.Helper, so failure records attribute to the caller). Only the intersection
# with anchored numeric locations found in the captured startup TUI output is
# emitted, unique and sorted, at most 100 records, plus one fixed summary.
# No raw source, path, message, or identifier is ever printed; compile
# failures and empty/missing captures emit only the fixed count=0 summary.
emit_startup_tui_line_diagnostic() {
  if [ "$STARTUP_TUI_LINE_DIAGNOSTIC_ENABLED" != "true" ]; then
    return 0
  fi
  local log_path="$1"
  local line_count=0 emitted_lines=0
  if [ -f "$STARTUP_TUI_TEST_GO" ] && [ -f "$log_path" ] && LC_ALL=C grep -Fq '=== RUN   ' "$log_path" 2>/dev/null; then
    while IFS= read -r line_number; do
      case "$line_number" in
        ''|*[!0-9]*|0*) continue ;;
      esac
      if [ "${#line_number}" -gt 6 ]; then
        continue
      fi
      if [ "$emitted_lines" -lt 100 ]; then
        printf 'SURGUI_TUI_LINE platform=linux line=%s\n' "$line_number"
        emitted_lines=$((emitted_lines + 1))
      fi
      line_count=$((line_count + 1))
    done < <(
      LC_ALL=C awk '
        BEGIN { line_prefix = "startup_selection_test.go:"; allowed_count = 0 }
        FNR == NR {
          if ($0 ~ /\.(Fatal|Fatalf|Error|Errorf)/ || $0 ~ /newTUIStartupMembershipFixture\(/ || $0 ~ /enqueueTUIStartupMembership\(/ || $0 ~ /waitStarted\(/ || $0 ~ /shutdownTUIStartupManagerBounded\(/ || $0 ~ /setupTestEnv\(/) {
            if (FNR >= 1 && FNR <= 999999) {
              allowed[FNR] = 1
              order[++allowed_count] = FNR
            }
          }
          next
        }
        {
          line = $0
          sub(/\r$/, "", line)
          sub(/^[[:space:]]*/, "", line)
          if (substr(line, 1, length(line_prefix)) != line_prefix) next
          rest = substr(line, length(line_prefix) + 1)
          if (rest !~ /^[0-9]+:/) next
          sub(/:.*/, "", rest)
          if (length(rest) < 1 || length(rest) > 6) next
          if (substr(rest, 1, 1) == "0") next
          if (rest in allowed) seen[rest] = 1
        }
        END {
          for (i = 1; i <= allowed_count; i++) {
            n = order[i]
            canonical = sprintf("%d", n)
            if (canonical in seen) print canonical
          }
        }
      ' "$STARTUP_TUI_TEST_GO" "$log_path" 2>/dev/null
    )
  fi
  printf 'SURGUI_TUI_LINE_SUMMARY platform=linux count=%d\n' "$line_count"
}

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
for patch_file in "$PATCH" "$PATCH_COLLISION" "$PATCH_REPLACE" "$PATCH_PROMPT" "$PATCH_STATE_LOCK" "$PATCH_ATTEMPT"; do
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

echo "Applying attempt lifecycle fence patch strictly after state lock (fail closed on mismatch)..."
(
  cd "$SRC_DIR"
  if ! git apply --check --verbose "$PATCH_ATTEMPT"; then
    echo "ERROR: attempt lifecycle patch check failed" >&2
    exit 1
  fi
  if ! git apply --verbose "$PATCH_ATTEMPT"; then
    echo "ERROR: attempt lifecycle patch apply failed" >&2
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

echo "Verifying attempt lifecycle fence patch content..."
ATTEMPT_LIFECYCLE_GO="$SRC_DIR/internal/orchestrator/attempt_lifecycle.go"
ATTEMPT_IDENTITY_GO="$SRC_DIR/internal/store/attempt_identity.go"
for required_file in "$ATTEMPT_LIFECYCLE_GO" "$ATTEMPT_IDENTITY_GO"; do
  if [ ! -f "$required_file" ]; then
    echo "ERROR: attempt lifecycle patch file missing: $required_file" >&2
    exit 1
  fi
done
for required in \
  'func (mgr *LifecycleManager) attemptIDUnavailable' \
  'func (mgr *LifecycleManager) acquireAttemptAdmission' \
  'func (mgr *LifecycleManager) attemptCheckResume' \
  'func (mgr *LifecycleManager) processAttemptRemoval'; do
  if ! grep -Fq "$required" "$ATTEMPT_LIFECYCLE_GO"; then
    echo "ERROR: attempt lifecycle patch lacks required marker: $required" >&2
    exit 1
  fi
done
for required in \
  'func AttemptIdentityState' \
  'func AttemptIDUnavailable' \
  'func BeginAttemptRetirement' \
  'func DeleteDownloadStateRecord' \
  'func CompleteAttemptRetirement' \
  'func ConfirmAttemptRetirement'; do
  if ! grep -Fq "$required" "$ATTEMPT_IDENTITY_GO"; then
    echo "ERROR: durable attempt identity store lacks required marker: $required" >&2
    exit 1
  fi
done
echo "Verifying admission checkpoint wiring (BeginAdmission wired; enqueue CommitAdmission DRAFT wired and unverified; narrow resumeOne admission guard wired; startup cleanup deferral guard wired; restart cleanup enforcement, marker resurrection, public API status mapping, and e2e remain NOT wired/NOT verified)..."
ADMISSION_COMMIT_GO="$SRC_DIR/internal/store/admission_commit.go"
ADMISSION_COMMIT_TEST_GO="$SRC_DIR/internal/store/admission_commit_test.go"
for required_file in "$ADMISSION_COMMIT_GO" "$ADMISSION_COMMIT_TEST_GO"; do
  if [ ! -f "$required_file" ]; then
    echo "ERROR: admission commit primitive file missing: $required_file" >&2
    exit 1
  fi
done
for required in \
  'AdmissionIntent' \
  'AdmissionCommitted' \
  'ErrAdmissionOutcomeUnknown' \
  'func AdmissionState' \
  'admissionStateLocked' \
  'func BeginAdmission' \
  'func CommitAdmission' \
  'func IsAdmissionOutcomeUnknown' \
  'atomicWrite'; do
  if ! grep -Fq "$required" "$ADMISSION_COMMIT_GO"; then
    echo "ERROR: admission commit primitive lacks required marker: $required" >&2
    exit 1
  fi
done
if grep -Fq 'os.Remove' "$ADMISSION_COMMIT_GO"; then
  echo "ERROR: admission commit primitive must never remove files." >&2
  exit 1
fi
for required in \
  'mgr.attemptEventIsStale' \
  'mgr.processAttemptRemoval' \
  'renameArtifactNoReplace'; do
  if ! grep -Fq "$required" "$SRC_DIR/internal/orchestrator/events.go"; then
    echo "ERROR: lifecycle event worker lacks required marker: $required" >&2
    exit 1
  fi
done
for forbidden in 'RemoveIncompleteFile' 'finalizeCompletedFile' 'renameCompletedFile'; do
  if grep -Fq "$forbidden" "$SRC_DIR/internal/orchestrator/events.go"; then
    echo "ERROR: lifecycle event worker retains forbidden file-removal marker: $forbidden" >&2
    exit 1
  fi
done
for forbidden in 'RemoveIncompleteFile' 'os.Remove'; do
  if grep -Fq "$forbidden" "$ATTEMPT_LIFECYCLE_GO"; then
    echo "ERROR: attempt lifecycle removal path retains file-unlink marker: $forbidden" >&2
    exit 1
  fi
done
if ! grep -Fq 'func (bus *EventBus) PublishContext' "$SRC_DIR/internal/orchestrator/event_bus.go" || ! grep -Fq 'AddWithPreparationAndBeforeStart' "$SRC_DIR/internal/orchestrator/manager.go"; then
  echo "ERROR: bounded attempt event ordering or publication markers missing" >&2
  exit 1
fi
if ! grep -Fq 'ErrMetadataWriteUnconfirmed' "$SRC_DIR/internal/store/state.go"; then
  echo "ERROR: metadata-write uncertainty marker missing" >&2
  exit 1
fi
for required in 'ErrStartupCleanupDeferred' 'startupCleanupAdmissionGuardLocked' 'deferStartupCleanup'; do
  if ! grep -Fq "$required" "$SRC_DIR/internal/store/state.go"; then
    echo "ERROR: startup cleanup admission safety marker missing: $required" >&2
    exit 1
  fi
done
if ! grep -Fq 'func (p *Scheduler) RemovalSettled' "$SRC_DIR/internal/scheduler/scheduler.go" || ! grep -Fq 'func (p *Scheduler) SetWorkerDoneHookForTest' "$SRC_DIR/internal/scheduler/scheduler.go" || ! grep -Fq 'func (p *Scheduler) AddWithPreparationAndBeforeStart' "$SRC_DIR/internal/scheduler/scheduler.go"; then
  echo "ERROR: scheduler lacks full settlement or deterministic outcome fence" >&2
  exit 1
fi
for required in 'StopUnconfirmed' 'RemovalUnconfirmed'; do
  if ! grep -Fq "$required" "$SRC_DIR/internal/scheduler/scheduler.go" || ! grep -Fq "$required" "$SRC_DIR/internal/orchestrator/pause_resume.go"; then
    echo "ERROR: scheduler/orchestrator lacks unconfirmed active removal marker: $required" >&2
    exit 1
  fi
done
for required in \
  'acquireAttemptAdmission' \
  'attemptBeforeAdmissionHook' \
  'attemptIDUnavailable(cfg.ID)' \
  'store.BeginAdmission(cfg.ID)' \
  'working reservation was retained'; do
  if ! grep -Fq "$required" "$SRC_DIR/internal/orchestrator/manager.go"; then
    echo "ERROR: enqueue admission lacks required marker: $required" >&2
    exit 1
  fi
done
for required in \
  'attemptCheckResume' \
  'attemptResumeAfterCheckHook' \
  'attemptPhaseRetiring' \
  'attemptPhaseRemovalPending' \
  'store.ConfirmAttemptRetirement' \
  'resumeAdmissionGuard' \
  'store.AdmissionState(id)'; do
  if ! grep -Fq "$required" "$SRC_DIR/internal/orchestrator/pause_resume.go"; then
    echo "ERROR: resume/cancel lifecycle lacks required marker: $required" >&2
    exit 1
  fi
done

echo "Checking gofmt on patched files..."
GOFMT_OUT=""
GOFMT_STATUS=0
GOFMT_FILES=(
  "$HTTP_SERVER_GO"
  "$CMD_TEST_GO"
  "$SETTINGS_GO"
  "$STATE_LOCK_GO"
  "$SRC_DIR/cmd/state_store_lock_unix.go"
  "$SRC_DIR/cmd/state_store_lock_windows.go"
  "$STATE_OWNERSHIP_GO"
  "$RESTART_HANDOFF_UNIX_GO"
  "$RESTART_HANDOFF_WINDOWS_GO"
  "$SRC_DIR/cmd/root.go"
  "$SRC_DIR/cmd/server.go"
  "$SRC_DIR/cmd/fetch_session.go"
  "$SRC_DIR/cmd/http_api.go"
  "$SRC_DIR/cmd/root_downloads.go"
  "$SRC_DIR/cmd/root_startup.go"
  "$SRC_DIR/cmd/rm.go"
  "$SRC_DIR/cmd/connect.go"
  "$SRC_DIR/cmd/startup_selection_test.go"
  "$ATTEMPT_LIFECYCLE_GO"
  "$ATTEMPT_IDENTITY_GO"
  "$SRC_DIR/internal/orchestrator/event_bus.go"
  "$SRC_DIR/internal/orchestrator/events.go"
  "$SRC_DIR/internal/orchestrator/manager.go"
  "$SRC_DIR/internal/orchestrator/pause_resume.go"
  "$SRC_DIR/internal/orchestrator/removal_publication_test.go"
  "$SRC_DIR/internal/scheduler/scheduler.go"
  "$SRC_DIR/internal/store/admission_commit.go"
  "$SRC_DIR/internal/store/admission_commit_test.go"
  "$SRC_DIR/internal/store/db.go"
  "$SRC_DIR/internal/store/state.go"
  "$SRC_DIR/internal/store/sync_dir_unix.go"
  "$SRC_DIR/internal/store/sync_dir_windows.go"
  "$SRC_DIR/internal/types/errors.go"
  "$SRC_DIR/internal/types/events.go"
  "$SRC_DIR/internal/types/models.go"
  "$SRC_DIR/internal/service/interface.go"
  "$SRC_DIR/internal/service/local_service.go"
  "$SRC_DIR/internal/service/local_service_test.go"
  "$SRC_DIR/internal/service/remote_service.go"
  "$SRC_DIR/internal/tui/model.go"
  "$SRC_DIR/internal/tui/update_dashboard.go"
  "$SRC_DIR/internal/tui/update_events.go"
  "$SRC_DIR/internal/tui/startup_selection_test.go"
)
for gofmt_file in "${GOFMT_FILES[@]}"; do
  if [ ! -f "$gofmt_file" ]; then
    echo "ERROR: gofmt target missing after patching: $gofmt_file" >&2
    exit 1
  fi
done
GOFMT_OUT="$(gofmt -l "${GOFMT_FILES[@]}")" || GOFMT_STATUS=$?
if [ "$GOFMT_STATUS" -ne 0 ]; then
  echo "ERROR: gofmt execution failed with exit code ${GOFMT_STATUS}." >&2
  exit 1
fi
if [ -n "$GOFMT_OUT" ]; then
  echo "ERROR: patched files not gofmt-clean: $GOFMT_OUT" >&2
  exit 1
fi
check_staged_gofmt() {
  local staged_file="$1"
  local staged_out=""
  local staged_status=0
  staged_out="$(gofmt -l "$staged_file")" || staged_status=$?
  if [ "$staged_status" -ne 0 ]; then
    echo "ERROR: gofmt execution failed for staged file: $staged_file" >&2
    exit 1
  fi
  if [ -n "$staged_out" ]; then
    echo "ERROR: staged file not gofmt-clean: $staged_file" >&2
    exit 1
  fi
}

echo "Running managed + related Go tests (fail closed, clean env, bounded log)..."
if ! run_clean_bounded_test "$MANAGED_TEST_LOG" go test -p 1 ./cmd/ -run 'TestSurguiManaged|TestFindAvailablePort|TestStartHTTPServer|TestBindServerListener' -count=1 -v; then
  echo "ERROR: managed/related go test failed (bounded output retained privately)" >&2
  exit 1
fi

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
check_staged_gofmt "$COLLISION_TEST_DEST"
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

echo "Running collision naming regression tests (fail closed, clean env, bounded log)..."
COLLISION_TEST_STATUS=0
run_clean_bounded_test "$COLLISION_TEST_LOG" go test -p 1 ./internal/orchestrator -run "^(${COLLISION_RUN_PATTERN})$" -count=1 -v || COLLISION_TEST_STATUS=$?
emit_collision_compile_diagnostic_before_run collision_naming "$COLLISION_TEST_STATUS" "$COLLISION_TEST_LOG"
for name in "${COLLISION_TEST_NAMES[@]}"; do
  if ! grep -Fq "=== RUN   ${name}" "$COLLISION_TEST_LOG"; then
    echo "ERROR: go test did not run expected collision naming test: $name (zero-match guard)." >&2
    exit 1
  fi
done
if [ "$COLLISION_TEST_STATUS" -ne 0 ]; then
  emit_collision_failed_test_names collision_naming "$COLLISION_TEST_LOG" "${COLLISION_TEST_NAMES[@]}"
  echo "ERROR: collision naming go test failed with exit code ${COLLISION_TEST_STATUS}." >&2
  exit 1
fi
for name in "${ATTEMPT_ORCH_TEST_NAMES[@]}"; do
  RUN_COUNT="$(grep -Fxc -- "=== RUN   ${name}" "$COLLISION_TEST_LOG" 2>/dev/null || true)"
  PASS_COUNT="$(grep -Ec -- "^--- PASS: ${name} \([0-9]+\.[0-9]+s\)$" "$COLLISION_TEST_LOG" 2>/dev/null || true)"
  SKIP_COUNT="$(grep -Ec -- "^[[:space:]]*--- SKIP: ${name}([/ ]|$)" "$COLLISION_TEST_LOG" 2>/dev/null || true)"
  if [ "${RUN_COUNT:-0}" -ne 1 ] || [ "${PASS_COUNT:-0}" -ne 1 ] || [ "${SKIP_COUNT:-0}" -ne 0 ]; then
    echo "ERROR: attempt lifecycle test selection mismatch for $name (run=${RUN_COUNT:-0} pass=${PASS_COUNT:-0} skip=${SKIP_COUNT:-0})." >&2
    exit 1
  fi
  printf 'SURGUI_ATTEMPT_TEST package=internal/orchestrator name=%s run=RUN pass=PASS skip=NONE\n' "$name"
done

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
check_staged_gofmt "$COLLISION_API_TEST_DEST"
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

echo "Running collision API regression tests (fail closed, clean env, bounded log)..."
COLLISION_API_TEST_STATUS=0
run_clean_bounded_test "$COLLISION_API_TEST_LOG" go test -p 1 ./cmd -run "^(${COLLISION_API_RUN_PATTERN})$" -count=1 -v || COLLISION_API_TEST_STATUS=$?
emit_collision_compile_diagnostic_before_run collision_api "$COLLISION_API_TEST_STATUS" "$COLLISION_API_TEST_LOG"
for name in "${COLLISION_API_TEST_NAMES[@]}"; do
  if ! grep -Fq "=== RUN   ${name}" "$COLLISION_API_TEST_LOG"; then
    echo "ERROR: go test did not run expected collision API test: $name (zero-match guard)." >&2
    exit 1
  fi
done
if [ "$COLLISION_API_TEST_STATUS" -ne 0 ]; then
  emit_collision_failed_test_names collision_api "$COLLISION_API_TEST_LOG" "${COLLISION_API_TEST_NAMES[@]}"
  echo "ERROR: collision API go test failed with exit code ${COLLISION_API_TEST_STATUS}." >&2
  exit 1
fi
for name in "${ATTEMPT_API_TEST_NAMES[@]}"; do
  RUN_COUNT="$(grep -Fxc -- "=== RUN   ${name}" "$COLLISION_API_TEST_LOG" 2>/dev/null || true)"
  PASS_COUNT="$(grep -Ec -- "^--- PASS: ${name} \([0-9]+\.[0-9]+s\)$" "$COLLISION_API_TEST_LOG" 2>/dev/null || true)"
  SKIP_COUNT="$(grep -Ec -- "^[[:space:]]*--- SKIP: ${name}([/ ]|$)" "$COLLISION_API_TEST_LOG" 2>/dev/null || true)"
  if [ "${RUN_COUNT:-0}" -ne 1 ] || [ "${PASS_COUNT:-0}" -ne 1 ] || [ "${SKIP_COUNT:-0}" -ne 0 ]; then
    echo "ERROR: attempt lifecycle API selection mismatch for $name (run=${RUN_COUNT:-0} pass=${PASS_COUNT:-0} skip=${SKIP_COUNT:-0})." >&2
    exit 1
  fi
  printf 'SURGUI_ATTEMPT_TEST package=cmd name=%s run=RUN pass=PASS skip=NONE\n' "$name"
done

echo "Running admission storage primitive and enqueue intent checkpoint tests (bounded, fail closed)..."
ADMISSION_COMMIT_RUN_PATTERN=""
for name in "${ADMISSION_COMMIT_TEST_NAMES[@]}"; do
  if ! grep -Fq "func ${name}(t *testing.T)" "$ADMISSION_COMMIT_TEST_GO"; then
    echo "ERROR: admission commit test source lacks expected test: $name" >&2
    exit 1
  fi
  if [ -z "$ADMISSION_COMMIT_RUN_PATTERN" ]; then
    ADMISSION_COMMIT_RUN_PATTERN="$name"
  else
    ADMISSION_COMMIT_RUN_PATTERN="${ADMISSION_COMMIT_RUN_PATTERN}|${name}"
  fi
done
ADMISSION_COMMIT_TEST_STATUS=0
run_clean_bounded_test "$ADMISSION_COMMIT_TEST_LOG" go test -p 1 ./internal/store -run "^(${ADMISSION_COMMIT_RUN_PATTERN})$" -count=1 -v || ADMISSION_COMMIT_TEST_STATUS=$?
if [ "$ADMISSION_COMMIT_TEST_STATUS" -ne 0 ]; then
  emit_admission_commit_failed_test_diagnostic "$ADMISSION_COMMIT_TEST_LOG"
fi
if grep -Eq -- '^[[:space:]]*--- SKIP:' "$ADMISSION_COMMIT_TEST_LOG" 2>/dev/null; then
  echo "ERROR: admission commit store test reported an explicit capability skip (including unavailable Windows symlink privilege); no-skip gate fails closed." >&2
  exit 1
fi
for name in "${ADMISSION_COMMIT_TEST_NAMES[@]}"; do
  RUN_COUNT="$(grep -Fxc -- "=== RUN   ${name}" "$ADMISSION_COMMIT_TEST_LOG" 2>/dev/null || true)"
  PASS_COUNT="$(grep -Ec -- "^--- PASS: ${name} \([0-9]+\.[0-9]+s\)$" "$ADMISSION_COMMIT_TEST_LOG" 2>/dev/null || true)"
  SKIP_COUNT="$(grep -Ec -- "^[[:space:]]*--- SKIP: ${name}( |$)" "$ADMISSION_COMMIT_TEST_LOG" 2>/dev/null || true)"
  if [ "${RUN_COUNT:-0}" -ne 1 ] || [ "${PASS_COUNT:-0}" -ne 1 ] || [ "${SKIP_COUNT:-0}" -ne 0 ]; then
    echo "ERROR: admission commit store test selection mismatch for $name (run=${RUN_COUNT:-0} pass=${PASS_COUNT:-0} skip=${SKIP_COUNT:-0})." >&2
    exit 1
  fi
  printf 'SURGUI_ADMISSION_COMMIT_TEST package=internal/store name=%s run=RUN pass=PASS skip=NONE\n' "$name"
done
if [ "$ADMISSION_COMMIT_TEST_STATUS" -ne 0 ]; then
  echo "ERROR: admission commit store go test failed with exit code ${ADMISSION_COMMIT_TEST_STATUS}." >&2
  exit 1
fi

echo "Verifying admission-managed startup selection wiring and privacy..."
STARTUP_CMD_TEST_GO="$SRC_DIR/cmd/startup_selection_test.go"
STARTUP_TUI_TEST_GO="$SRC_DIR/internal/tui/startup_selection_test.go"
for required_file in "$STARTUP_CMD_TEST_GO" "$STARTUP_TUI_TEST_GO"; do
  if [ ! -f "$required_file" ]; then
    echo "ERROR: startup selection test file missing: $required_file" >&2
    exit 1
  fi
done
for required in 'admission_managed,omitempty' 'scheduler_member,omitempty' 'ShouldAutoResumeAtStartup' 'AdmissionManaged *bool' 'SchedulerMember *bool'; do
  if ! grep -Fq "$required" "$SRC_DIR/internal/types/models.go"; then
    echo "ERROR: admission provenance or scheduler membership status field lacks required marker: $required" >&2
    exit 1
  fi
done
for required in 'admissionManagedPointer' 'AdmissionManaged = admissionManagedPointer' 'schedulerMemberPointer' 'schedulerMemberPointer(true)' 'schedulerMemberPointer(false)' 'ErrDownloadListUnavailable' 'sanitizeDownloadListError'; do
  if ! grep -Fq "$required" "$SRC_DIR/internal/service/local_service.go"; then
    echo "ERROR: local service provenance or scheduler membership mapping lacks required marker: $required" >&2
    exit 1
  fi
done
if ! grep -Fq 'types.ShouldAutoResumeAtStartup' "$SRC_DIR/cmd/root_startup.go"; then
  echo "ERROR: server startup selection lacks admission-managed policy marker" >&2
  exit 1
fi
for required in 'ShouldAutoResumeAtStartup' 'startupResumeIDs' 'startupResumeCmd' 'downloadModelFromLiveStatus' 'SchedulerMember != nil' 's.SchedulerMember != nil && !*s.SchedulerMember' 's.SchedulerMember != nil && *s.SchedulerMember' 'schedulerMembershipUnknown' 'QueuedSchedulerUnconfirmedMessage'; do
  if ! grep -Fq "$required" "$SRC_DIR/internal/tui/model.go"; then
    echo "ERROR: TUI startup selection lacks required marker: $required" >&2
    exit 1
  fi
done
if ! grep -Fq 'downloadModelFromLiveStatus' "$SRC_DIR/internal/tui/update_events.go"; then
  echo "ERROR: TUI resync lacks live status mapping marker" >&2
  exit 1
fi
if ! grep -Fq 'd.schedulerMembershipUnknown' "$SRC_DIR/internal/tui/update_dashboard.go"; then
  echo "ERROR: TUI manual toggle lacks unknown-membership guard marker" >&2
  exit 1
fi
if grep -Fq 'downloadModelFromStatus' "$SRC_DIR/internal/tui/update_events.go"; then
  echo "ERROR: TUI resync still uses startup selector mapping" >&2
  exit 1
fi
for required in 'loadRemoteStartupStatuses' 'newRemoteRootModel'; do
  if ! grep -Fq "$required" "$SRC_DIR/cmd/connect.go"; then
    echo "ERROR: remote startup connection lacks required marker: $required" >&2
    exit 1
  fi
done
if grep -Fq 'remoteStartupProvenanceError' "$SRC_DIR/cmd/connect.go"; then
  echo "ERROR: remote startup connection still rejects missing provenance" >&2
  exit 1
fi

echo "Running local download service membership and store-failure tests (bounded, fail closed)..."
STARTUP_SERVICE_TEST_GO="$SRC_DIR/internal/service/local_service_test.go"
if [ ! -f "$STARTUP_SERVICE_TEST_GO" ]; then
  echo "ERROR: startup service test file missing: $STARTUP_SERVICE_TEST_GO" >&2
  exit 1
fi
STARTUP_SERVICE_RUN_PATTERN=""
for name in "${STARTUP_SERVICE_TEST_NAMES[@]}"; do
  if ! grep -Fq "func ${name}(t *testing.T)" "$STARTUP_SERVICE_TEST_GO"; then
    echo "ERROR: startup service test source lacks expected test: $name" >&2
    exit 1
  fi
  if [ -z "$STARTUP_SERVICE_RUN_PATTERN" ]; then
    STARTUP_SERVICE_RUN_PATTERN="$name"
  else
    STARTUP_SERVICE_RUN_PATTERN="${STARTUP_SERVICE_RUN_PATTERN}|${name}"
  fi
done
STARTUP_SERVICE_TEST_STATUS=0
run_clean_bounded_test "$STARTUP_SERVICE_TEST_LOG" go test -p 1 ./internal/service -run "^(${STARTUP_SERVICE_RUN_PATTERN})$" -count=1 -v || STARTUP_SERVICE_TEST_STATUS=$?
if grep -Eq -- '^[[:space:]]*--- SKIP:' "$STARTUP_SERVICE_TEST_LOG" 2>/dev/null; then
  echo "ERROR: startup service test reported an explicit skip; no-skip gate fails closed." >&2
  exit 1
fi
for name in "${STARTUP_SERVICE_TEST_NAMES[@]}"; do
  RUN_COUNT="$(grep -Fxc -- "=== RUN   ${name}" "$STARTUP_SERVICE_TEST_LOG" 2>/dev/null || true)"
  PASS_COUNT="$(grep -Ec -- "^--- PASS: ${name} \([0-9]+\.[0-9]+s\)$" "$STARTUP_SERVICE_TEST_LOG" 2>/dev/null || true)"
  SKIP_COUNT="$(grep -Ec -- "^[[:space:]]*--- SKIP: ${name}( |$)" "$STARTUP_SERVICE_TEST_LOG" 2>/dev/null || true)"
  if [ "${RUN_COUNT:-0}" -ne 1 ] || [ "${PASS_COUNT:-0}" -ne 1 ] || [ "${SKIP_COUNT:-0}" -ne 0 ]; then
    echo "ERROR: startup service test selection mismatch for $name (run=${RUN_COUNT:-0} pass=${PASS_COUNT:-0} skip=${SKIP_COUNT:-0})." >&2
    exit 1
  fi
  printf 'SURGUI_STARTUP_SELECTION_TEST package=internal/service name=%s run=RUN pass=PASS skip=NONE\n' "$name"
done
if [ "$STARTUP_SERVICE_TEST_STATUS" -ne 0 ]; then
  echo "ERROR: startup service go test failed with exit code ${STARTUP_SERVICE_TEST_STATUS}." >&2
  exit 1
fi

# Emit only source-allowlisted assertion locations; never reproduce captured text.
# Use the existing CI location-diagnostic flag, and additionally check the runner.
# A compile failure, panic, missing input, or no matching location has one fixed
# no-location record. The source allowlist is built independently of the log.
emit_admission_http_line_diagnostic() {
  [ "${GITHUB_ACTIONS:-}" = "true" ] && [ "$STARTUP_TUI_LINE_DIAGNOSTIC_ENABLED" = "true" ] || return 0
  local source_path="$1" log_path="$2" result
  if [ -f "$source_path" ] && [ -f "$log_path" ] && result="$(LC_ALL=C awk '
    FILENAME == ARGV[1] {
      source_lines = FNR
      if ($0 ~ /(^|[^[:alnum:]_])t[.](Fatal|Fatalf|Error|Errorf)[[:space:]]*\(/ ||
          $0 ~ /(^|[^[:alnum:]_])(request|checkState)[[:space:]]*\(/)
        allowed[FNR] = 1
      next
    }
    /^=== RUN   / { ran = 1 }
    /^[[:space:]]*panic:/ { panicked = 1 }
    {
      text = $0
      while (match(text, /(^|[[:space:]\/\\])admission_http_test[.]go:[0-9]+:/)) {
        location = substr(text, RSTART, RLENGTH)
        sub(/^.*[.]go:/, "", location)
        sub(/:$/, "", location)
        if (length(location) <= 6 && (location + 0) in allowed)
          found[location + 0] = 1
        text = substr(text, RSTART + RLENGTH)
      }
    }
    END {
      count = 0
      if (ran && !panicked)
        for (i = 1; i <= source_lines && count < 100; i++)
          if (i in found) {
            printf "SURGUI_ADMISSION_HTTP_LINE line=%d\n", i
            count++
          }
      if (!count) print "SURGUI_ADMISSION_HTTP_NO_LOCATION"
    }
  ' "$source_path" "$log_path" 2>/dev/null)" && [ -n "$result" ]; then
    printf '%s\n' "$result"
  else
    printf 'SURGUI_ADMISSION_HTTP_NO_LOCATION\n'
  fi
}

echo "Running admission-managed startup selection tests (cmd, bounded, fail closed)..."
STARTUP_CMD_RUN_PATTERN=""
for name in "${STARTUP_CMD_TEST_NAMES[@]}"; do
  test_source="$STARTUP_CMD_TEST_GO"
  if [ "$name" = "TestAdmissionHTTPRouter" ]; then
    test_source="$SRC_DIR/cmd/admission_http_test.go"
  fi
  if ! grep -Fq "func ${name}(t *testing.T)" "$test_source"; then
    echo "ERROR: startup cmd test source lacks expected test: $name" >&2
    exit 1
  fi
  if [ -z "$STARTUP_CMD_RUN_PATTERN" ]; then
    STARTUP_CMD_RUN_PATTERN="$name"
  else
    STARTUP_CMD_RUN_PATTERN="${STARTUP_CMD_RUN_PATTERN}|${name}"
  fi
done
STARTUP_CMD_TEST_STATUS=0
run_clean_bounded_test "$STARTUP_CMD_TEST_LOG" go test -p 1 ./cmd -run "^(${STARTUP_CMD_RUN_PATTERN})$" -count=1 -v || STARTUP_CMD_TEST_STATUS=$?
if [ "$STARTUP_CMD_TEST_STATUS" -ne 0 ]; then
  emit_admission_http_line_diagnostic "$SRC_DIR/cmd/admission_http_test.go" "$STARTUP_CMD_TEST_LOG"
fi
if grep -Eq -- '^[[:space:]]*--- SKIP:' "$STARTUP_CMD_TEST_LOG" 2>/dev/null; then
  echo "ERROR: startup cmd test reported an explicit skip; no-skip gate fails closed." >&2
  exit 1
fi
for name in "${STARTUP_CMD_TEST_NAMES[@]}"; do
  RUN_COUNT="$(grep -Fxc -- "=== RUN   ${name}" "$STARTUP_CMD_TEST_LOG" 2>/dev/null || true)"
  PASS_COUNT="$(grep -Ec -- "^--- PASS: ${name} \([0-9]+\.[0-9]+s\)$" "$STARTUP_CMD_TEST_LOG" 2>/dev/null || true)"
  SKIP_COUNT="$(grep -Ec -- "^[[:space:]]*--- SKIP: ${name}( |$)" "$STARTUP_CMD_TEST_LOG" 2>/dev/null || true)"
  if [ "${RUN_COUNT:-0}" -ne 1 ] || [ "${PASS_COUNT:-0}" -ne 1 ] || [ "${SKIP_COUNT:-0}" -ne 0 ]; then
    echo "ERROR: startup cmd test selection mismatch for $name (run=${RUN_COUNT:-0} pass=${PASS_COUNT:-0} skip=${SKIP_COUNT:-0})." >&2
    exit 1
  fi
  printf 'SURGUI_STARTUP_SELECTION_TEST package=cmd name=%s run=RUN pass=PASS skip=NONE\n' "$name"
done
if [ "$STARTUP_CMD_TEST_STATUS" -ne 0 ]; then
  echo "ERROR: startup cmd go test failed with exit code ${STARTUP_CMD_TEST_STATUS}." >&2
  exit 1
fi

echo "Running admission-managed startup selection tests (TUI, bounded, fail closed)..."
STARTUP_TUI_RUN_PATTERN=""
for name in "${STARTUP_TUI_TEST_NAMES[@]}"; do
  if ! grep -Fq "func ${name}(t *testing.T)" "$STARTUP_TUI_TEST_GO"; then
    echo "ERROR: startup TUI test source lacks expected test: $name" >&2
    exit 1
  fi
  if [ -z "$STARTUP_TUI_RUN_PATTERN" ]; then
    STARTUP_TUI_RUN_PATTERN="$name"
  else
    STARTUP_TUI_RUN_PATTERN="${STARTUP_TUI_RUN_PATTERN}|${name}"
  fi
done
STARTUP_TUI_TEST_STATUS=0
run_clean_bounded_test "$STARTUP_TUI_TEST_LOG" go test -p 1 ./internal/tui -run "^(${STARTUP_TUI_RUN_PATTERN})$" -count=1 -v || STARTUP_TUI_TEST_STATUS=$?
if [ "$STARTUP_TUI_TEST_STATUS" -ne 0 ]; then
  emit_startup_tui_line_diagnostic "$STARTUP_TUI_TEST_LOG"
fi
if grep -Eq -- '^[[:space:]]*--- SKIP:' "$STARTUP_TUI_TEST_LOG" 2>/dev/null; then
  echo "ERROR: startup TUI test reported an explicit skip; no-skip gate fails closed." >&2
  exit 1
fi
for name in "${STARTUP_TUI_TEST_NAMES[@]}"; do
  RUN_COUNT="$(grep -Fxc -- "=== RUN   ${name}" "$STARTUP_TUI_TEST_LOG" 2>/dev/null || true)"
  PASS_COUNT="$(grep -Ec -- "^--- PASS: ${name} \([0-9]+\.[0-9]+s\)$" "$STARTUP_TUI_TEST_LOG" 2>/dev/null || true)"
  SKIP_COUNT="$(grep -Ec -- "^[[:space:]]*--- SKIP: ${name}( |$)" "$STARTUP_TUI_TEST_LOG" 2>/dev/null || true)"
  if [ "${RUN_COUNT:-0}" -ne 1 ] || [ "${PASS_COUNT:-0}" -ne 1 ] || [ "${SKIP_COUNT:-0}" -ne 0 ]; then
    echo "ERROR: startup TUI test selection mismatch for $name (run=${RUN_COUNT:-0} pass=${PASS_COUNT:-0} skip=${SKIP_COUNT:-0})." >&2
    exit 1
  fi
  printf 'SURGUI_STARTUP_SELECTION_TEST package=internal/tui name=%s run=RUN pass=PASS skip=NONE\n' "$name"
done
for name in "${STARTUP_TUI_MANDATORY_SUBTESTS[@]}"; do
  short_name="${name##*/}"
  if ! grep -Fq "\"${short_name}\"" "$STARTUP_TUI_TEST_GO"; then
    echo "ERROR: startup TUI test source lacks expected mandatory subtest: $name" >&2
    exit 1
  fi
  RUN_COUNT="$(grep -Fxc -- "=== RUN   ${name}" "$STARTUP_TUI_TEST_LOG" 2>/dev/null || true)"
  PASS_COUNT="$(grep -Ec -- "^[[:space:]]*--- PASS: ${name} \([0-9]+\.[0-9]+s\)$" "$STARTUP_TUI_TEST_LOG" 2>/dev/null || true)"
  SKIP_COUNT="$(grep -Ec -- "^[[:space:]]*--- SKIP: ${name}( |$)" "$STARTUP_TUI_TEST_LOG" 2>/dev/null || true)"
  if [ "${RUN_COUNT:-0}" -ne 1 ] || [ "${PASS_COUNT:-0}" -ne 1 ] || [ "${SKIP_COUNT:-0}" -ne 0 ]; then
    echo "ERROR: startup TUI mandatory subtest selection mismatch for $name (run=${RUN_COUNT:-0} pass=${PASS_COUNT:-0} skip=${SKIP_COUNT:-0})." >&2
    exit 1
  fi
  printf 'SURGUI_STARTUP_SELECTION_TEST package=internal/tui subtest=%s run=RUN pass=PASS skip=NONE\n' "$name"
done
if [ "$STARTUP_TUI_TEST_STATUS" -ne 0 ]; then
  echo "ERROR: startup TUI go test failed with exit code ${STARTUP_TUI_TEST_STATUS}." >&2
  exit 1
fi
printf 'SURGUI_ADMISSION_CHECKPOINT begin_wired=YES commit_wired=DRAFT resume_guard_wired=YES startup_cleanup_deferral_wired=YES restart_resume_wired=NO api_status_mapping_wired=NO e2e_tests=NO whole_protocol_safe=NO startup_selection_wired=YES\n'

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
check_staged_gofmt "$STATE_LOCK_TEST_DEST"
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

echo "Compiling store-scoped advisory state lock test binary (private staged executable; bounded per-process deadline and process-group cleanup)..."
RUN_BOUNDED_CLEAN_ENV=("${STATE_LOCK_CLEAN_ENV[@]}")
STATE_LOCK_COMPILE_STATUS=0
run_clean_bounded_process "$STATE_LOCK_COMPILE_LOG" "$STATE_LOCK_TEST_LOG_CAP" "$STATE_LOCK_COMPILE_DEADLINE" \
  go test -c -o "$STATE_LOCK_TEST_BIN" ./cmd || STATE_LOCK_COMPILE_STATUS=$?
if [ -n "$BOUNDED_PROCESS_ERROR" ]; then
  case "$BOUNDED_PROCESS_ERROR" in
    timeout) state_lock_fail compile_timeout ;;
    log_cap_exceeded) state_lock_fail compile_output_cap_exceeded ;;
    *) state_lock_fail compile_failed ;;
  esac
fi
if [ "$STATE_LOCK_COMPILE_STATUS" -ne 0 ]; then
  state_lock_fail compile_failed
fi
if [ ! -f "$STATE_LOCK_TEST_BIN" ] || [ ! -x "$STATE_LOCK_TEST_BIN" ]; then
  state_lock_fail compile_missing
fi

echo "Running store-scoped advisory state lock in-process tests (direct test binary, bounded, fail closed)..."
RUN_BOUNDED_CLEAN_ENV=("${STATE_LOCK_CLEAN_ENV[@]}")
STATE_LOCK_TEST_STATUS=0
run_clean_bounded_process "$STATE_LOCK_TEST_LOG" "$STATE_LOCK_TEST_LOG_CAP" "$STATE_LOCK_TEST_DEADLINE" \
  "$STATE_LOCK_TEST_BIN" \
    -test.run "^(${STATE_LOCK_RUN_PATTERN})$" -test.v -test.count=1 -test.timeout=180s || STATE_LOCK_TEST_STATUS=$?
if [ -n "$BOUNDED_PROCESS_ERROR" ]; then
  case "$BOUNDED_PROCESS_ERROR" in
    timeout) state_lock_fail timeout ;;
    log_cap_exceeded) state_lock_fail log_cap_exceeded ;;
    log_missing|capture_failed) state_lock_fail capture_failed ;;
    *) state_lock_fail test_failed ;;
  esac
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
printf 'SURGUI_STATE_LOCK_TEST_UNVERIFIED platform=linux scope=in_process_only real_cross_process_ownership=UNVERIFIED actual_tui_restart=UNVERIFIED compile_process_tree_teardown=timeout_process_group_cleanup compile_outer_fallback=per_process_deadline full_safety_pass=NO reason=real_process_fixture_excluded\n'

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

echo "Running scheduler filename resolution regression tests (fail closed, clean env, bounded log)..."
SCHEDULER_TEST_STATUS=0
run_clean_bounded_test "$SCHEDULER_TEST_LOG" go test -p 1 ./internal/scheduler -run "^(${SCHEDULER_RUN_PATTERN})$" -count=1 -v || SCHEDULER_TEST_STATUS=$?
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

echo "Compiling Surge for linux/amd64 (reproducible flags, clean env, bounded non-public log)..."
RUN_BOUNDED_CLEAN_ENV=("${TEST_CLEAN_ENV[@]}" "GOOS=linux" "GOARCH=amd64")
BUILD_STATUS=0
run_clean_bounded_process "$BUILD_LOG" "$TEST_LOG_CAP" "$BUILD_PROCESS_DEADLINE" \
  go build -trimpath -ldflags="-s -w" -o "$OUT" . || BUILD_STATUS=$?
if [ -n "$BOUNDED_PROCESS_ERROR" ] || [ "$BUILD_STATUS" -ne 0 ]; then
  echo "ERROR: Surge linux build failed (reason=${BOUNDED_PROCESS_ERROR:-command_failed}; private bounded output retained)" >&2
  exit 1
fi

chmod 0755 "$OUT"

echo "Checking Tauri resource destination and executability..."
test -f "$OUT"
test -x "$OUT"
test -f "$REPO_ROOT/src-tauri/resources/Surge-LICENSE"
ls -l "$OUT" "$REPO_ROOT/src-tauri/resources/Surge-LICENSE"

echo "OK: staged Tauri resource: src-tauri/resources/surge-x86_64-unknown-linux-gnu"
