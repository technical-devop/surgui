# Build pinned Surge v0.13.1 for Windows x64 with the loopback-only bind patch,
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
#   failure aborts. The Windows state-lock gate is split into a separate
#   compile step (`go test -c` to a private staged executable) and direct
#   execution of that test binary for exactly the five selected no-child
#   in-process tests (exclusive/independent stores and restart-retry
#   contention/timeout/non-contention/env-flag). Both compile and test start
#   with a cleared child environment and explicit minimal allowlist (isolated
#   state/HOME/XDG/temp/cache, no inherited CI secrets); raw output is never
#   emitted or uploaded. The direct test-binary process has a wall-clock
#   deadline, kill/wait of the actual Process handle before reporting, and
#   strictly capped in-memory output that is parsed but never logged. It
#   requires exact RUN/PASS and rejects SKIP. Compile may spawn tools, so it
#   relies on the existing per-job Actions timeout as its outer fallback; the
#   compile process-tree teardown is NOT independently verified here. It
#   never runs the canonical junction test or the real-process fixture, and
#   emits per-platform markers: Windows in-process only; real cross-process
#   ownership and actual TUI restart are UNVERIFIED, not a full safety pass.
# - A separate Windows startup diagnostic test runs after those tests. It is
#   nonfatal evidence only: stdout/stderr are discarded without buffering and
#   one allowlisted startup CI_DIAG marker plus one allowlisted preflight
#   CI_DIAG marker are read from small bounded marker files (go_unknown /
#   go_preflight_unknown on failure/timeout). PowerShell 7 is required for
#   bounded process-tree Kill(true) cleanup of the direct test-binary handle
#   used by the state-lock gate and by this diagnostic when enabled. The
#   state-lock compile step's process-tree teardown is NOT independently
#   verified; the existing per-job Actions timeout is its outer fallback. The
#   state-lock test process itself is killed/waited via its actual Process
#   handle before any result is reported.
#   The diagnostic is opt-in gated: it runs only when BOTH
#   SURGUI_CI_STARTUP_DIAGNOSTIC=1 and GITHUB_ACTIONS=true are set (set by the
#   GitHub workflow build step) and is intended for a GitHub-hosted workflow.
#   Without both variables the diagnostic is skipped entirely and this script
#   behaves exactly as it did before the probe existed. The probe is
#   comparison evidence only, not a claim of full isolation: process-tree
#   cleanup after a timeout is not independently verified, so cleanup remains
#   unverified until runner teardown.
# - All temporary files stay inside a unique, exclusively created per-run
#   directory under .\.surge-stage\ (gitignored), e.g.
#   .\.surge-stage\run-<guid>\. The script never deletes or overwrites any
#   preexisting file or directory under .\.surge-stage\; source, archive,
#   TMPDIR/TMP/TEMP, GOTMPDIR, GOCACHE, GOMODCACHE, and GOPATH all live
#   inside that per-run directory. Nothing is written to host default temp
#   or cache locations. The only intended write outside the per-run
#   directory is the final Tauri resource binary at $Out below.
# - Upstream MIT notice is verified byte-for-byte against the committed copy.
$ErrorActionPreference = 'Stop'

# Startup diagnostic opt-in: the probe is gated only by the explicit opt-in
# SURGUI_CI_STARTUP_DIAGNOSTIC=1 AND GITHUB_ACTIONS=true, both required, and
# is intended for a GitHub-hosted workflow. When either is absent the whole
# diagnostic (setup, copy, run, marker handling) is skipped below and the
# build keeps its original, probe-free behavior.
$DiagnosticEnabled = ([string]$env:SURGUI_CI_STARTUP_DIAGNOSTIC -ceq '1') -and ([string]$env:GITHUB_ACTIONS -ceq 'true')
# Collision failed-test diagnostics opt-in: requires both the explicit
# workflow flag SURGUI_CI_COLLISION_FAILED_TEST_DIAGNOSTIC=1 and
# GITHUB_ACTIONS=true. Otherwise failed-test names are not emitted.
$CollisionFailedTestDiagnosticEnabled = ([string]$env:SURGUI_CI_COLLISION_FAILED_TEST_DIAGNOSTIC -ceq '1') -and ([string]$env:GITHUB_ACTIONS -ceq 'true')
$AdmissionCommitFailedTestDiagnosticEnabled = ([string]$env:GITHUB_ACTIONS -ceq 'true')
# CI-only startup TUI location diagnostics opt-in: requires GITHUB_ACTIONS=true
# (set by the runner). Without it no SURGUI_TUI_LINE record is emitted and the
# normal fail-closed gates are unchanged. Records are bounded numeric locations
# only: no raw source, paths, messages, or identifiers are ever printed.
$StartupTuiLineDiagnosticEnabled = ([string]$env:GITHUB_ACTIONS -ceq 'true')

# PowerShell 7 is required for bounded process-tree cleanup (Kill($true)):
# the state-lock gate always uses it, and the startup diagnostic uses it when
# enabled. Fail closed with a static message before any staging state exists.
if ($PSVersionTable.PSVersion.Major -lt 7) {
  throw 'This script requires PowerShell 7 (pwsh) for bounded process-tree cleanup. Refusing to build.'
}

$Version = (Get-Content "$PSScriptRoot\..\third-party\surge\SURGE_VERSION" -Raw).Trim()
$ExpectedSha = (Get-Content "$PSScriptRoot\..\third-party\surge\SURGE_SHA256" -Raw).Trim().ToLowerInvariant()
$CodeloadUrl = "https://codeload.github.com/SurgeDM/Surge/tar.gz/refs/tags/$Version"

$RepoRoot = (Resolve-Path "$PSScriptRoot\..").Path
$Stage = Join-Path $RepoRoot '.surge-stage'
$Patch = Join-Path $RepoRoot 'third-party\surge\surge-bind-loopback.patch'
$CollisionPatch = Join-Path $RepoRoot 'third-party\surge\surge-collision-naming.patch'
$ReplacePatch = Join-Path $RepoRoot 'third-party\surge\surge-collision-replace.patch'
$PromptPatch = Join-Path $RepoRoot 'third-party\surge\surge-collision-prompt.patch'
$StateLockPatch = Join-Path $RepoRoot 'third-party\surge\surge-state-lock.patch'
$AttemptPatch = Join-Path $RepoRoot 'third-party\surge\surge-attempt-lifecycle.patch'
$DiagnosticTest = Join-Path $RepoRoot 'third-party\surge\windows-startup-diagnostic_test.go'
$CollisionTest = Join-Path $RepoRoot 'third-party\surge\collision-naming_test.go'
$CollisionAPITest = Join-Path $RepoRoot 'third-party\surge\collision-api_test.go'
$StateLockTest = Join-Path $RepoRoot 'third-party\surge\state_lock_test.go'
# Exactly the five in-process state-lock tests whose bodies spawn no child
# processes. The canonical junction test and real-process fixture are
# deliberately not run by the Windows build gate.
$StateLockTestNames = @(
  'TestSurguiStateLockExclusiveAndIndependentStore',
  'TestSurguiStateLockRestartRetryContentionThenAcquire',
  'TestSurguiStateLockRestartRetryTimeout',
  'TestSurguiStateLockRestartRetryFailsClosedOnNonContention',
  'TestSurguiStateLockRestartRetryEnvFlag'
)
$SchedulerTestNames = @(
  'TestUniqueFilePath_Preservation'
)
$CollisionAPITestNames = @(
  'TestSurguiAdmissionErrorCorrelation',
  'TestSurguiAdmissionRealLifecycleCorrelation',
  'TestSurguiAdmissionBatchNoFabricatedHistory',
  'TestSurguiAdmissionBatchStopsAfterAmbiguousItem',
  'TestSurguiAdmissionMixedBatchRealLifecycle',
  'TestSurguiAdmissionBatchPriorResultsPrivacy',
  'TestSurguiCollisionAskRealDestination',
  'TestSurguiCollisionAskDoesNotOverwriteLateDestination',
  'TestSurguiCollisionAskResolvesCategoryDestination',
  'TestSurguiCollisionAskCompletedHistoryStillQueues',
  'TestSurguiCollisionCompletedHistoryDownloadAnyway',
  'TestSurguiCollisionCompletedHistoryReplace',
  'TestSurguiCollisionCompletedHistoryCancel',
  'TestSurguiCollisionStalePersistedDownloadingRowDownloadAnyway',
  'TestSurguiCollisionActiveDuplicateBlocked',
  'TestSurguiCollisionLegacyDuplicateWarningStillRejects',
  'TestSurguiCollisionAskExtensionApprovalStillRejects',
  'TestSurguiCollisionExpiredPendingDecisionActivelyRemoved',
  'TestSurguiCollisionDecisionStoreRejectsPutAfterShutdown',
  'TestSurguiCollisionDecisionStoreConcurrentShutdownAndPut',
  'TestSurguiCollisionDecisionCancelIsSingleUse',
  'TestSurguiCollisionDecisionExtensionTimeoutPreservedInScope',
  'TestSurguiCollisionDecisionDownloadAnywayExtensionTimeout',
  'TestSurguiCollisionDecisionReplaceExtensionTimeout',
  'TestSurguiCollisionDecisionDownloadAnywayCreatesNumberedFile',
  'TestSurguiCollisionDecisionDownloadAnywayStillNumbersIfOriginalDisappears',
  'TestSurguiCollisionDecisionDownloadAnywayDoesNotOverwriteLateNumberedDestination',
  'TestSurguiCollisionDecisionReplaceKeepsOriginalBackup',
  'TestSurguiCollisionReplaceRejectsTargetChangedAfterPrompt',
  'TestSurguiCollisionReplaceStopsIfTargetChangesDuringTransfer',
  'TestSurguiCollisionReplacementTargetSnapshotRejectsSymlinkAndWorkingOnly',
  'TestSurguiCollisionDecisionRejectsMalformedRequestWithoutConsumingToken',
  'TestSurguiCollisionDecisionRejectsUnknownActionWithoutConsumingToken',
  'TestSurguiCollisionDecisionRejectsWrongMethodWithoutConsumingToken',
  'TestSurguiCollisionDecisionRejectsOversizeBodyWithoutConsumingToken',
  'TestSurguiCollisionRecoveryLookupRejectsUnauthorized',
  'TestSurguiCollisionRecoveryLookupRejectsWrongMethod',
  'TestSurguiCollisionRecoveryLookupReturnsBasenamesOnly',
  'TestSurguiCollisionRecoveryLookupMissingOrTamperedIsGeneric',
  'TestSurguiCollisionRecoveryLookupAfterRestart',
  'TestSurguiCollisionDecisionReplayActiveDuplicateBlocked',
  'TestSurguiAttemptSameURLUniqueIDsAndSafeRemoval',
  'TestSurguiAttemptEnqueueIntentFailureAPIRedaction',
  'TestSurguiAttemptRetirementFenceAndNewerArtifactProtection',
  'TestSurguiAttemptLegacyRestartAndSafeRemoval',
  'TestSurguiAttemptDefaultFinalizationRejectsLateDestinationAndRetainsFiles',
  'TestSurguiAttemptPurgeFailsClosedWithoutDeleting',
  'TestSurguiAttemptRecordRemovalHelpRetainsIncompleteFile',
  'TestSurguiAttemptStartupIntegrityRetainsRemovedWorkingFileBesideActive',
  'TestSurguiAttemptStartupIntegrityDefersManagedCleanup',
  'TestSurguiRecordRetirementHTTPConditionalPreservesFilesAndRejectsReplacement',
  'TestSurguiRecordRetirementHTTPUnsupportedPendingAndMissingFailClosed'
)
$CollisionTestName = 'TestCollisionNamingBrowserSuffixPreservesExistingFile'
$ReplacementTestName = 'TestCollisionNamingReplacePolicyPreservesOriginalAsBackup'
$CollisionTestNames = @(
  $CollisionTestName,
  $ReplacementTestName,
  'TestCollisionAskInferredFilenameWhenProbeFails',
  'TestCollisionAskLenientContentDispositionFilenameNoOverwrite',
  'TestCollisionAskConcurrentSameURLAdmissionBlocked',
  'TestCollisionReplaceSkipsPreexistingBackupNames',
  'TestCollisionReplaceRejectsNonRegularFiles',
  'TestCollisionReplaceRetainsBackupAndWorkingOnPublishFailure',
  'TestCollisionReplaceDoesNotClobberRacingDestination',
  'TestCollisionReplaceFailsClosedWhenNoReplaceUnsupported',
  'TestCollisionReplaceFailsClosedWhenDestinationChangedBeforeBackupMove',
  'TestCollisionReplacePolicyRejectedWithoutMutation',
  'TestCollisionReplaceReplayWithoutAuthorizationFailsClosed',
  'TestCollisionReplaceIntegrityFailureBeforeBackup',
  'TestCollisionReplaceAuthorizedRejectsSymlinkTarget',
  'TestCollisionReplaceDuplicateCompletionClaimsAuthorizationOnce',
  'TestCollisionReplaceResumeRequiresLiveAuthorization',
  'TestCollisionReplaceConcurrentBindClaimsOnce',
  'TestCollisionReplaceCancelRevokesAuthorizationOnce',
  'TestCollisionReplaceCancellationCannotReturnBeforePublication',
  'TestCollisionReplaceCancelDuringPublicationPersistenceWindow',
  'TestCollisionReplaceCancelBeforeCompletionDoesNotResurrectRecord',
  'TestCollisionReplaceLateEventErrorAfterRemovalDoesNotResurrectRecord',
  'TestCollisionReplaceTerminalPersistenceFailureRetainsPublishedTarget',
  'TestCollisionReplaceRemovalEventRevokesAuthorizationOnce',
  'TestCollisionReplaceIntegrityFailureRevokesAuthorizationOnce',
  'TestCollisionReplacePauseDoesNotRevokeAuthorization',
  'TestCollisionReplaceEnqueueCleanupFailureIsStable',
  'TestCollisionReplaceErrorEventStaysGeneric',
  'TestCollisionReplaceSchedulerHashMismatchRevokesAuthorization',
  'TestCollisionReplaceFailsClosedWhenWorkingBytesChangeBeforeLifecycleRename',
  'TestCollisionReplaceStableWorkingBytesMatchingDigestPublishes',
  'TestCollisionReplaceWorkingDigestRecheckPublishesMatchingBytes',
  'TestCollisionReplaceWorkingDigestRecheckPreservesNoDigestBehavior',
  'TestCollisionReplaceWorkingDigestRecheckFailsClosedOnMismatchWithoutReplay',
  'TestCollisionReplaceWorkingDigestRecheckFailsClosedOnOpenError',
  'TestCollisionReplaceWorkingDigestRecheckFailsClosedOnReadError',
  'TestCollisionReplaceWorkingDigestRecheckFailsClosedOnPathChange',
  'TestCollisionReplaceWorkingDigestRecheckDoesNotBlockOnSubstitutedSpecialFile',
  'TestCollisionReplaceWorkingDigestRecheckHonorsCancellation',
  'TestCollisionReplaceCancelDuringSlowWorkingHashIsBounded',
  'TestCollisionReplaceSparseErrorEventPreservesMarker',
  'TestCollisionReplaceSparseErrorEventPreservesDigestIntent',
  'TestCollisionReplaceSparseErrorEventSavedSnapshotPreservesDigestIntent',
  'TestCollisionReplaceEventErrorSerializedWithCancel',
  'TestCollisionReplaceCancelWinsEventErrorPublicationGate',
  'TestCollisionReplaceRecoveryManifestPersistsExactMapping',
  'TestCollisionReplaceRecoveryFailsClosedOnPreexistingCandidateOrManifest',
  'TestCollisionReplaceRecoveryManifestWriteFailurePreservesFiles',
  'TestCollisionReplaceRecoveryPostBackupPublishFailureRequiresRecovery',
  'TestCollisionReplaceRecoveryManifestLookupRejectsTampering',
  'TestCollisionReplaceRecoverySurvivesChildProcessCrash',
  'TestCollisionReplaceRecoveryCrashChildHelper',
  'TestCollisionReplaceRecoveryPartialManifestWriteFailsClosed',
  'TestCollisionReplaceRecoveryManifestSyncFailureFailsClosed',
  'TestCollisionReplaceRecoveryManifestCloseFailureFailsClosed',
  'TestCollisionReplaceRecoveryRestrictiveUmaskFailsClosed',
  'TestCollisionReplaceRecoveryManifestHasNoSensitiveData',
  'TestCollisionReplaceRecoveryWindowsPrivacyIsDataMinimization',
  'TestCollisionReplaceRecoveryRejectsInvalidPathsBeforeMove',
  'TestCollisionReplaceRecoveryManifestReopenFailurePreservesFiles',
  'TestCollisionReplaceRecoveryStatusReportsExistenceOnly',
  'TestCollisionReplaceRecoveryMappingIndependentLifecycle',
  'TestCollisionReplaceRecoveryLookupAnchoredAcrossCategoryMove',
  'TestCollisionReplaceRecoveryMappingCommitFailurePreservesFiles',
  'TestCollisionReplaceRecoveryMappingFailureRetainsSubstitutedMarker',
  'TestCollisionReplaceRecoveryManifestReadDoesNotBlockOnSubstitutedSpecialFile',
  'TestCollisionReplacementCancelUnderEventBackpressureMakesProgress',
  'TestCollisionEnqueueUnderEventBackpressureMakesProgress',
  'TestCollisionMixedPolicyConcurrentSameURLAdmissionBlocked',
  'TestCollisionAskFinalizingSameURLAdmissionBlocked',
  'TestSurguiAttemptActiveCancelSettlesAndSuppressesRetry',
  'TestSurguiAttemptRemovalRetainsFilesAndRetriesFailedDelete',
  'TestSurguiAttemptResumeDeleteSerialized',
  'TestSurguiAttemptEnqueueIDRecheckUnderAuthority',
  'TestSurguiAttemptStaleAdmissionStateFencesEnqueueID',
  'TestSurguiAttemptPostReservationUnavailableRetainsSubstitutedReservation',
  'TestSurguiAttemptAdmissionStateCheckPreservesInjectedSentinel',
  'TestSurguiAttemptAdmissionStateCheckErrorSanitized',
  'TestSurguiAttemptEnqueueIntentFailureAbortsBeforeMetadata',
  'TestSurguiAttemptCommitUncertainPreservesState',
  'TestSurguiAttemptUnsupportedMasterPreservesHistoryAndRejectsAdmission',
  'TestSurguiAttemptRemovalUnconfirmedWhenBusUnavailable',
  'TestSurguiAttemptPendingTombstoneRestartRecovery',
  'TestSurguiAttemptStaleRemovalRejectedAcrossRestart',
  'TestSurguiAttemptRetryPublishHeldCancelWaitsForSettlement',
  'TestSurguiAttemptDurabilityReplayRequiresDirectorySync',
  'TestSurguiAttemptDetailOnlyRemovalRetiresMetadata',
  'TestSurguiAttemptQueuedCancelSettlesWithoutWorker',
  'TestSurguiAttemptHeldRetryQueuedPauseCancel',
  'TestSurguiAttemptEventOrderingTerminalAware',
  'TestSurguiAttemptRetiredShortcutRequiresDurableDirectorySync',
  'TestSurguiAttemptMetadataWriteUncertainPreservesBothCopies',
  'TestSurguiAttemptEventOrderingFastCompletionAndPauseCancel',
  'TestSurguiAttemptResumeRejectsUnreadableOrCorruptDetail',
  'TestSurguiAttemptHeldQueuedPublicationCancelRetainsFiles',
  'TestSurguiAttemptResumeAdmissionGuardMarked',
  'TestSurguiAttemptResumeAdmissionGuardUnmarked',
  'TestSurguiAttemptResumeBatchAdmissionGuard',
  'TestSurguiAttemptConditionalRetirementTOCTOURetainsReplacement'
)
$AttemptAPITestNames = @(
  'TestSurguiAttemptSameURLUniqueIDsAndSafeRemoval',
  'TestSurguiAttemptEnqueueIntentFailureAPIRedaction',
  'TestSurguiAttemptRetirementFenceAndNewerArtifactProtection',
  'TestSurguiAttemptLegacyRestartAndSafeRemoval',
  'TestSurguiAttemptDefaultFinalizationRejectsLateDestinationAndRetainsFiles',
  'TestSurguiAttemptPurgeFailsClosedWithoutDeleting',
  'TestSurguiAttemptRecordRemovalHelpRetainsIncompleteFile',
  'TestSurguiAttemptStartupIntegrityRetainsRemovedWorkingFileBesideActive',
  'TestSurguiAttemptStartupIntegrityDefersManagedCleanup',
  'TestSurguiRecordRetirementHTTPConditionalPreservesFilesAndRejectsReplacement',
  'TestSurguiRecordRetirementHTTPUnsupportedPendingAndMissingFailClosed'
)
$AttemptOrchTestNames = @(
  'TestSurguiAttemptActiveCancelSettlesAndSuppressesRetry',
  'TestSurguiAttemptRemovalRetainsFilesAndRetriesFailedDelete',
  'TestSurguiAttemptResumeDeleteSerialized',
  'TestSurguiAttemptEnqueueIDRecheckUnderAuthority',
  'TestSurguiAttemptStaleAdmissionStateFencesEnqueueID',
  'TestSurguiAttemptPostReservationUnavailableRetainsSubstitutedReservation',
  'TestSurguiAttemptAdmissionStateCheckPreservesInjectedSentinel',
  'TestSurguiAttemptAdmissionStateCheckErrorSanitized',
  'TestSurguiAttemptEnqueueIntentFailureAbortsBeforeMetadata',
  'TestSurguiAttemptCommitUncertainPreservesState',
  'TestSurguiAttemptUnsupportedMasterPreservesHistoryAndRejectsAdmission',
  'TestSurguiAttemptRemovalUnconfirmedWhenBusUnavailable',
  'TestSurguiAttemptPendingTombstoneRestartRecovery',
  'TestSurguiAttemptStaleRemovalRejectedAcrossRestart',
  'TestSurguiAttemptRetryPublishHeldCancelWaitsForSettlement',
  'TestSurguiAttemptDurabilityReplayRequiresDirectorySync',
  'TestSurguiAttemptDetailOnlyRemovalRetiresMetadata',
  'TestSurguiAttemptQueuedCancelSettlesWithoutWorker',
  'TestSurguiAttemptHeldRetryQueuedPauseCancel',
  'TestSurguiAttemptEventOrderingTerminalAware',
  'TestSurguiAttemptRetiredShortcutRequiresDurableDirectorySync',
  'TestSurguiAttemptMetadataWriteUncertainPreservesBothCopies',
  'TestSurguiAttemptEventOrderingFastCompletionAndPauseCancel',
  'TestSurguiAttemptResumeRejectsUnreadableOrCorruptDetail',
  'TestSurguiAttemptHeldQueuedPublicationCancelRetainsFiles',
  'TestSurguiAttemptResumeAdmissionGuardMarked',
  'TestSurguiAttemptResumeAdmissionGuardUnmarked',
  'TestSurguiAttemptResumeBatchAdmissionGuard',
  'TestSurguiAttemptConditionalRetirementTOCTOURetainsReplacement'
)
$AdmissionCommitTestNames = @(
  'TestAdmissionRecoverySnapshotCases',
  'TestAdmissionRecoverySnapshotSyncFailureAndLock',
  'TestAdmissionCommitDurableBeginCommit',
  'TestAdmissionCommitInjectedPreRenameErrorPreservesOldState',
  'TestAdmissionCommitInjectedPostRenameSyncUncertainty',
  'TestAdmissionStateConfirmsRegistryDirectorySync',
  'TestAdmissionCommitRejectsSymlinkAndSpecialRegistryPaths',
  'TestAdmissionCommitRejectsCorruptOrUnsupportedRegistry',
  'TestAdmissionCommitPreservesUnrelatedEntriesLegacyAndFiles',
  'TestAdmissionManagedRecordSurvivesReopenNormalizationSaveStateAndUpdates',
  'TestAdmissionManagedPreservedBySparseUpsertsAndCategoryMove',
  'TestAdmissionManagedLegacyGobRecordDefaultsFalse',
  'TestStartupCleanupAdmissionGuardDefersMixedRows',
  'TestStartupCleanupCommittedAndLegacyControls',
  'TestStartupCleanupStrictUnsupportedMasterPreserved',
  'TestStartupCleanupAdmissionGuardBoundedNoDeadlock',
  'TestSurguiRecordIncarnationPersistenceAndRestart',
  'TestSurguiRecordRetirementConditionalPreservesFilesAndRejectsReplacement',
  'TestSurguiRecordRetirementConditionalTOCTOU',
  'TestSurguiPendingRetirementRecoveryRejectsReplacementOnRestart',
  'TestSurguiPendingRetirementRecoveryValidMatchAndLegacyUnconditional',
  'TestSurguiPendingRetirementRecoveryCorruptAndOrphanFailClosed'
)
$StartupCmdTestNames = @(
  'TestAdmissionHTTPRouter',
  'TestStartupSelection_AdmissionManagedQueuedPolicy',
  'TestStartupSelection_ExplicitManualResumeIgnoresSetting',
  'TestStartupSelection_AmbiguousEnqueuePostRenameSyncRecoversCommitted',
  'TestStartupSelection_RemoteMixedVersionMissingProvenanceConnects'
)
$StartupTuiTestNames = @(
  'TestTUIStartupSelection_QueuedProvenanceAndSetting',
  'TestTUIStartupSelection_HeldQueuedManualToggle',
  'TestTUIStartupSelection_LocalServiceProvenance',
  'TestTUIStartupSelection_RemoteServiceProvenance',
  'TestTUIStartupSelection_ResyncLiveMappingAndToggle',
  'TestTUIStartupSelection_RealServiceSchedulerMembership',
  'TestTUIStartupSelection_UnknownMembershipNoControl',
  'TestTUIStartupSelection_RealLocalServiceUnknownMembership',
  'TestTUIStartupSelection_RealLocalServiceStoreFailureResync',
  'TestTUIStartupSelection_OldRemoteUnknownMembershipNoControl'
)
$StartupTuiMandatorySubtests = @(
  'TestTUIStartupSelection_UnknownMembershipNoControl/managed_setting_on',
  'TestTUIStartupSelection_UnknownMembershipNoControl/managed_setting_off',
  'TestTUIStartupSelection_UnknownMembershipNoControl/legacy_setting_on',
  'TestTUIStartupSelection_UnknownMembershipNoControl/legacy_setting_off',
  'TestTUIStartupSelection_UnknownMembershipNoControl/resync_setting_on',
  'TestTUIStartupSelection_UnknownMembershipNoControl/resync_setting_off'
)
$StartupServiceTestNames = @(
  'TestLocalDownloadService_ListMembershipWithoutScheduler',
  'TestLocalDownloadService_ListStoreFailurePreservesErrorIdentity',
  'TestLocalDownloadService_ListStoreFailureRedactsPath',
  'TestLocalDownloadService_ConditionalRetirementPreservesFilesAndRejectsReplacement',
  'TestRemoteDownloadService_RecordRetirementFailClosed'
)
$Out = Join-Path $RepoRoot 'src-tauri\resources\surge-x86_64-pc-windows-msvc.exe'
$CommittedLicense = Join-Path $RepoRoot 'src-tauri\resources\Surge-LICENSE'

Write-Host "Surge pinned build: version=$Version"
Write-Host "Surge pinned build: codeload=$CodeloadUrl"

New-Item -ItemType Directory -Force -Path $Stage | Out-Null

# Narrow regression guard: fixed legacy staging paths must never be deleted
# or reused. This script contains no Remove-Item of staging content;
# per-run state lives only under a fresh, exclusively created $RunDir.
$ExpectedStage = Join-Path $RepoRoot '.surge-stage'
if ($Stage -ne $ExpectedStage) {
  throw "Staging dir escaped repo confinement: $Stage. Refusing to build."
}
# $Version is interpolated into a filename: fail closed on path separators.
if ($Version -notmatch '^[A-Za-z0-9._-]+$') {
  throw "Unsafe version for staging filename: $Version. Refusing to build."
}

# Exclusively create a unique per-run directory; never reuse or overwrite.
$RunDir = $null
$RunCreated = $false
for ($i = 0; $i -lt 10 -and -not $RunCreated; $i++) {
  $Candidate = Join-Path $Stage ('run-' + [System.Guid]::NewGuid().ToString('N'))
  if (Test-Path $Candidate) { continue }
  try {
    # No -Force: New-Item fails if the path already exists (exclusive).
    New-Item -ItemType Directory -Path $Candidate -ErrorAction Stop | Out-Null
    $RunDir = $Candidate
    $RunCreated = $true
  } catch {
    if (Test-Path $Candidate) { continue }
    throw
  }
}
if (-not $RunCreated) {
  throw 'Failed to create exclusive per-run staging directory. Refusing to build.'
}
# Confinement regression check: $RunDir must stay under $Stage.
$StagePrefix = $Stage + [System.IO.Path]::DirectorySeparatorChar
if (-not $RunDir.StartsWith($StagePrefix, [System.StringComparison]::OrdinalIgnoreCase)) {
  throw "Per-run dir escaped staging confinement: $RunDir. Refusing to build."
}

$Archive = Join-Path $RunDir "surge-$Version.tar.gz"
$SrcParent = Join-Path $RunDir 'src'
$SrcDir = Join-Path $SrcParent ('Surge-' + $Version.TrimStart('v'))
$CollisionTestDest = Join-Path $SrcDir 'internal\orchestrator\collision-naming_test.go'
$CollisionAPITestDest = Join-Path $SrcDir 'cmd\collision-api_test.go'
$StateLockTestDest = Join-Path $SrcDir 'cmd\state_lock_test.go'
$SandboxTmp = Join-Path $RunDir 'sandbox-tmp'
$GoTmp = Join-Path $RunDir 'gotmp'
$GoCache = Join-Path $RunDir 'gocache'
$GoModCache = Join-Path $RunDir 'gomodcache'
$GoPathDir = Join-Path $RunDir 'gopath'
$RunUserHome = Join-Path $RunDir 'user-home'
$RunXdgConfig = Join-Path $RunUserHome 'xdg-config'
$RunXdgState = Join-Path $RunUserHome 'xdg-state'
$RunXdgData = Join-Path $RunUserHome 'xdg-data'
$RunXdgCache = Join-Path $RunUserHome 'xdg-cache'
$RunXdgRuntime = Join-Path $RunUserHome 'xdg-runtime'
$RunXdgConfigDirs = Join-Path $RunUserHome 'xdg-config-dirs'
$RunXdgDataDirs = Join-Path $RunUserHome 'xdg-data-dirs'
$RunAppData = Join-Path $RunUserHome 'appdata'
$RunLocalAppData = Join-Path $RunUserHome 'localappdata'
$CollisionTestLog = Join-Path $RunDir 'collision-naming-test.log'
$CollisionAPITestLog = Join-Path $RunDir 'collision-api-test.log'
$StateLockTestBin = Join-Path $RunDir 'cmd-state-lock.test.exe'
$SchedulerTestLog = Join-Path $RunDir 'scheduler-filename-test.log'
$DiagnosticTestDest = Join-Path $SrcDir 'cmd\windows-startup-diagnostic_test.go'
$DiagnosticState = Join-Path $RunDir 'diagnostic-state'
$DiagAppData = Join-Path $DiagnosticState 'appdata'
$DiagLocalAppData = Join-Path $DiagnosticState 'localappdata'
$DiagUserProfile = Join-Path $DiagnosticState 'userprofile'
$DiagHome = Join-Path $DiagnosticState 'home'
$DiagTemp = Join-Path $DiagnosticState 'temp'
$DiagXdgConfig = Join-Path $DiagnosticState 'xdg-config'
$DiagXdgState = Join-Path $DiagnosticState 'xdg-state'
$DiagXdgData = Join-Path $DiagnosticState 'xdg-data'
$DiagXdgCache = Join-Path $DiagnosticState 'xdg-cache'
$DiagXdgRuntime = Join-Path $DiagnosticState 'xdg-runtime'
$DiagXdgConfigDirs = Join-Path $DiagnosticState 'xdg-config-dirs'
$DiagXdgDataDirs = Join-Path $DiagnosticState 'xdg-data-dirs'
$DiagnosticMarkerFile = Join-Path $RunDir 'diagnostic-marker.txt'
$DiagnosticPreflightFile = $DiagnosticMarkerFile + '.preflight'
# Separate sanitized numeric errno marker derived from the existing preflight
# marker path. Comparison only; the value is bounded to the fixed 16-bit range
# 0..65535. No raw error text is read or emitted.
$DiagnosticPreflightErrnoFile = $DiagnosticPreflightFile + '.errno'
$RunPrefix = $RunDir + [System.IO.Path]::DirectorySeparatorChar

# Never overwrite preexisting data: every per-run path must be absent
# (a fresh GUID dir guarantees this; presence means a bug or collision).
foreach ($p in @($Archive, $SrcParent, $SrcDir, $CollisionTestDest, $CollisionAPITestDest, $StateLockTestDest, $SandboxTmp, $GoTmp, $GoCache, $GoModCache, $GoPathDir, $RunUserHome, $RunXdgConfig, $RunXdgState, $RunXdgData, $RunXdgCache, $RunXdgRuntime, $RunXdgConfigDirs, $RunXdgDataDirs, $RunAppData, $RunLocalAppData, $CollisionTestLog, $CollisionAPITestLog, $StateLockTestBin, $SchedulerTestLog, $DiagnosticTestDest, $DiagnosticState, $DiagAppData, $DiagLocalAppData, $DiagUserProfile, $DiagHome, $DiagTemp, $DiagXdgConfig, $DiagXdgState, $DiagXdgData, $DiagXdgCache, $DiagXdgRuntime, $DiagXdgConfigDirs, $DiagXdgDataDirs, $DiagnosticMarkerFile, $DiagnosticPreflightFile, $DiagnosticPreflightErrnoFile)) {
  if (-not $p.StartsWith($RunPrefix, [System.StringComparison]::OrdinalIgnoreCase)) {
    throw "Per-run path escaped confinement: $p. Refusing to build."
  }
  if (Test-Path $p) {
    throw "Refusing to overwrite preexisting path: $p. Refusing to build."
  }
}

New-Item -ItemType Directory -Path $SrcParent | Out-Null
New-Item -ItemType Directory -Path $SandboxTmp | Out-Null
New-Item -ItemType Directory -Path $GoTmp | Out-Null
New-Item -ItemType Directory -Path $GoCache | Out-Null
New-Item -ItemType Directory -Path $GoModCache | Out-Null
New-Item -ItemType Directory -Path $GoPathDir | Out-Null
New-Item -ItemType Directory -Path $RunUserHome | Out-Null
foreach ($d in @($RunXdgConfig, $RunXdgState, $RunXdgData, $RunXdgCache, $RunXdgRuntime, $RunXdgConfigDirs, $RunXdgDataDirs, $RunAppData, $RunLocalAppData)) {
  New-Item -ItemType Directory -Path $d | Out-Null
}
# Diagnostic-only setup: created only when the opt-in gate is open.
if ($DiagnosticEnabled) {
  New-Item -ItemType Directory -Path $DiagnosticState | Out-Null
  foreach ($d in @($DiagAppData, $DiagLocalAppData, $DiagUserProfile, $DiagHome, $DiagTemp, $DiagXdgConfig, $DiagXdgState, $DiagXdgData, $DiagXdgCache, $DiagXdgRuntime, $DiagXdgConfigDirs, $DiagXdgDataDirs)) {
    New-Item -ItemType Directory -Path $d | Out-Null
  }
}
# Confine child-process temp (curl/tar) and Go caches to the per-run dir so
# no host default temp/cache is touched.
$env:TMPDIR = $SandboxTmp
$env:TMP = $SandboxTmp
$env:TEMP = $SandboxTmp
$env:GOTMPDIR = $GoTmp
$env:GOCACHE = $GoCache
$env:GOMODCACHE = $GoModCache
$env:GOPATH = $GoPathDir
# Confine user/home and XDG directories so cached XDG paths cannot escape.
$env:HOME = $RunUserHome
$env:USERPROFILE = $RunUserHome
$env:APPDATA = $RunAppData
$env:LOCALAPPDATA = $RunLocalAppData
$env:XDG_CONFIG_HOME = $RunXdgConfig
$env:XDG_STATE_HOME = $RunXdgState
$env:XDG_DATA_HOME = $RunXdgData
$env:XDG_CACHE_HOME = $RunXdgCache
$env:XDG_RUNTIME_DIR = $RunXdgRuntime
$env:XDG_CONFIG_DIRS = $RunXdgConfigDirs
$env:XDG_DATA_DIRS = $RunXdgDataDirs

Write-Host 'Downloading pinned Surge source archive (in-repo staging only)...'
& curl.exe -sSL --fail --retry 3 --max-time 300 -o $Archive $CodeloadUrl
if ($LASTEXITCODE -ne 0) { throw "curl failed with exit code $LASTEXITCODE" }

Write-Host 'Verifying SHA-256 (fail closed on mismatch)...'
$ActualSha = (Get-FileHash -Path $Archive -Algorithm SHA256).Hash.ToLowerInvariant()
if ($ActualSha -ne $ExpectedSha) {
  throw "SHA-256 mismatch for $Archive. Expected $ExpectedSha, got $ActualSha. Refusing to build."
}
Write-Host "SHA-256 OK: $ActualSha"

Write-Host 'Extracting archive...'
& tar -xzf $Archive -C $SrcParent
if ($LASTEXITCODE -ne 0) { throw "tar extract failed with exit code $LASTEXITCODE" }

if (-not (Test-Path (Join-Path $SrcDir 'go.mod'))) {
  throw "Expected source root not found: $SrcDir\go.mod"
}

Write-Host 'Verifying upstream MIT notice matches committed copy...'
$UpstreamLicense = Join-Path $SrcDir 'LICENSE'
$UpstreamBytes = [System.IO.File]::ReadAllBytes($UpstreamLicense)
$CommittedBytes = [System.IO.File]::ReadAllBytes($CommittedLicense)
if ($UpstreamBytes.Length -ne $CommittedBytes.Length) {
  throw 'src-tauri/resources/Surge-LICENSE differs from upstream LICENSE for ' + $Version + '. Refusing to build.'
}
for ($i = 0; $i -lt $UpstreamBytes.Length; $i++) {
  if ($UpstreamBytes[$i] -ne $CommittedBytes[$i]) {
    throw 'src-tauri/resources/Surge-LICENSE differs from upstream LICENSE for ' + $Version + ' (byte ' + $i + '). Refusing to build.'
  }
}

Write-Host 'Verifying patches have no diff --git headers (silently skipped under staging)...'
foreach ($PatchFile in @($Patch, $CollisionPatch, $ReplacePatch, $PromptPatch, $StateLockPatch, $AttemptPatch)) {
  if (Select-String -Path $PatchFile -Pattern '^diff --git' -Quiet) {
    throw "Patch $PatchFile contains 'diff --git' headers, which git apply silently skips when run from the gitignored staging subdir. Use traditional headers only."
  }
}

Write-Host 'Applying loopback patch strictly (fail closed on mismatch)...'
Push-Location $SrcDir
try {
  & git -c core.autocrlf=false apply --check --verbose $Patch
  if ($LASTEXITCODE -ne 0) { throw "git apply --check failed with exit code $LASTEXITCODE" }
  & git -c core.autocrlf=false apply --verbose $Patch
  if ($LASTEXITCODE -ne 0) { throw "git apply failed with exit code $LASTEXITCODE" }
} finally {
  Pop-Location
}

Write-Host 'Applying collision naming patch strictly after loopback (fail closed on mismatch)...'
Push-Location $SrcDir
try {
  & git -c core.autocrlf=false apply --check --verbose $CollisionPatch
  if ($LASTEXITCODE -ne 0) { throw "collision naming git apply --check failed with exit code $LASTEXITCODE" }
  & git -c core.autocrlf=false apply --verbose $CollisionPatch
  if ($LASTEXITCODE -ne 0) { throw "collision naming git apply failed with exit code $LASTEXITCODE" }
} finally {
  Pop-Location
}

Write-Host 'Applying collision replace lifecycle patch (authorized replacement only) strictly after naming (fail closed on mismatch)...'
Push-Location $SrcDir
try {
  & git -c core.autocrlf=false apply --check --verbose $ReplacePatch
  if ($LASTEXITCODE -ne 0) { throw "collision replace git apply --check failed with exit code $LASTEXITCODE" }
  & git -c core.autocrlf=false apply --verbose $ReplacePatch
  if ($LASTEXITCODE -ne 0) { throw "collision replace git apply failed with exit code $LASTEXITCODE" }
} finally {
  Pop-Location
}

Write-Host 'Applying opt-in collision prompt patch strictly after replace (fail closed on mismatch)...'
Push-Location $SrcDir
try {
  & git -c core.autocrlf=false apply --check --verbose $PromptPatch
  if ($LASTEXITCODE -ne 0) { throw "collision prompt git apply --check failed with exit code $LASTEXITCODE" }
  & git -c core.autocrlf=false apply --verbose $PromptPatch
  if ($LASTEXITCODE -ne 0) { throw "collision prompt git apply failed with exit code $LASTEXITCODE" }
} finally {
  Pop-Location
}

Write-Host 'Applying store-scoped advisory state lock patch strictly after prompt (fail closed on mismatch)...'
Push-Location $SrcDir
try {
  & git -c core.autocrlf=false apply --check --verbose $StateLockPatch
  if ($LASTEXITCODE -ne 0) { throw "store state lock git apply --check failed with exit code $LASTEXITCODE" }
  & git -c core.autocrlf=false apply --verbose $StateLockPatch
  if ($LASTEXITCODE -ne 0) { throw "store state lock git apply failed with exit code $LASTEXITCODE" }
} finally {
  Pop-Location
}

Write-Host 'Applying attempt lifecycle fence patch strictly after state lock (fail closed on mismatch)...'
Push-Location $SrcDir
try {
  & git -c core.autocrlf=false apply --check --verbose $AttemptPatch
  if ($LASTEXITCODE -ne 0) { throw "attempt lifecycle git apply --check failed with exit code $LASTEXITCODE" }
  & git -c core.autocrlf=false apply --verbose $AttemptPatch
  if ($LASTEXITCODE -ne 0) { throw "attempt lifecycle git apply failed with exit code $LASTEXITCODE" }
} finally {
  Pop-Location
}

Write-Host 'Verifying patched bind host defaults to loopback...'
$HttpServerFile = Join-Path $SrcDir 'cmd\root_http_server.go'
$SettingsFile = Join-Path $SrcDir 'internal\config\settings.go'
$PatchedLine = 'DefaultBindHost = "127.0.0.1"'
$OldLine = 'DefaultBindHost = "0.0.0.0"'
$PatchedMatches = @(Select-String -Path $SettingsFile -Pattern $PatchedLine -SimpleMatch)
if ($PatchedMatches.Count -ne 1) {
  throw "Expected exactly 1 occurrence of the loopback DefaultBindHost line in $SettingsFile, found $($PatchedMatches.Count). Refusing to build."
}
$OldMatches = @(Select-String -Path $SettingsFile -Pattern $OldLine -SimpleMatch)
if ($OldMatches.Count -ne 0) {
  throw "Expected 0 occurrences of the upstream 0.0.0.0 bind default in $SettingsFile, found $($OldMatches.Count). Refusing to build."
}
if (-not (Select-String -Path $SettingsFile -Pattern 'if strings.TrimSpace\(sVal\) == LoopbackBindHost' -Quiet)) {
  throw "bind_host validator does not reject non-loopback addresses. Refusing to build."
}

Write-Host 'Verifying Surgui-managed section (TLS-only, env-configured)...'
$HttpLines = Get-Content $HttpServerFile
$MarkerIdx = -1
for ($i = 0; $i -lt $HttpLines.Count; $i++) {
  if ($HttpLines[$i] -match 'Surgui-managed Surge server \(TLS-only loopback') { $MarkerIdx = $i; break }
}
if ($MarkerIdx -lt 0) {
  throw "Managed section marker not found in $HttpServerFile (patch skipped?). Refusing to build."
}
$ManagedSection = $HttpLines[$MarkerIdx..($HttpLines.Count - 1)] -join "`n"
$ManagedCode = ($ManagedSection -split "`n" | Where-Object { $_ -notmatch '^\s*//' }) -join "`n"
$Required = @(
  'surguiManagedHost = "127.0.0.1"',
  'func surguiManagedConfigFromEnv',
  'func bindSurguiManagedListener',
  'func loadSurguiManagedCert',
  'func newSurguiManagedServer',
  'func runSurguiManagedServer',
  'surgui-managed-server',
  'ServeTLS',
  'X509KeyPair',
  'TLSConfig',
  'MinVersion',
  'SURGUI_PORT',
  'SURGUI_TLS_CERT_PEM',
  'SURGUI_TLS_KEY_PEM',
  'SURGUI_AUTH_TOKEN'
)
foreach ($r in $Required) {
  if ($ManagedSection -notmatch [regex]::Escape($r)) {
    throw "Managed section lacks required marker: $r. Refusing to build."
  }
}
# Fail closed on insecure fallbacks, file-based TLS, or token persistence:
# no plaintext Serve/ListenAndServe, no port scan, no token-file writes,
# no legacy token inputs, no TLS file paths, no file-based cert loader,
# no raw cert/key error details.
$Forbidden = @(
  '.Serve(',
  'ListenAndServe',
  'findAvailablePort',
  'bindServerListener',
  'persistAuthToken',
  'ensureAuthToken',
  'writeTokenToFile',
  'resolveServerToken',
  'resolveTokenPath',
  'WriteFile',
  'ReadFile',
  'LoadX509KeyPair',
  'SURGUI_TLS_CERT_FILE',
  'SURGUI_TLS_KEY_FILE',
  'certFile',
  'keyFile',
  'CERT_FILE',
  'KEY_FILE',
  'cert/key: %v',
  'SURGE_TOKEN'
)
foreach ($f in $Forbidden) {
  if ($ManagedCode -match [regex]::Escape($f)) {
    throw "Managed section contains forbidden marker: $f. Refusing to build."
  }
}

Write-Host 'Verifying managed tests are present in cmd_test.go...'
$CmdTestFile = Join-Path $SrcDir 'cmd\cmd_test.go'
$TestLines = Get-Content $CmdTestFile
$TestIdx = -1
for ($i = 0; $i -lt $TestLines.Count; $i++) {
  if ($TestLines[$i] -match 'Tests for the Surgui-managed server') { $TestIdx = $i; break }
}
if ($TestIdx -lt 0) {
  throw "Managed test section marker not found in $CmdTestFile (patch skipped?). Refusing to build."
}
$TestSection = $TestLines[$TestIdx..($TestLines.Count - 1)] -join "`n"
$RequiredTests = @(
  'func TestSurguiManaged_ConfigMissingFailsClosed',
  'func TestSurguiManaged_ConfigInvalidPortFailsClosed',
  'func TestSurguiManaged_ConfigBadTokenFailsClosed',
  'func TestSurguiManaged_ConfigValid',
  'func TestSurguiManaged_BindsLoopbackOnly',
  'func TestSurguiManaged_TLSListenerServesHTTPS',
  'func TestSurguiManaged_NoPlaintextFallback',
  'func TestSurguiManaged_PortCollisionFailsClosed',
  'func TestSurguiManaged_WrongCertFailsClosed',
  'func TestSurguiManaged_TokenNotPersisted',
  'func TestSurguiManaged_BindHostDefaultsToLoopback',
  'func TestSurguiManaged_DefaultServerListenerBindsLoopback',
  'func TestSurguiManaged_NonLoopbackBindHostFailsBeforeListen'
)
foreach ($t in $RequiredTests) {
  if ($TestSection -notmatch [regex]::Escape($t)) {
    throw "Managed test missing: $t. Refusing to build."
  }
}

Write-Host 'Verifying managed tests use in-memory PEM contract (no TLS files)...'
$RequiredPemTests = @(
  'SURGUI_TLS_CERT_PEM',
  'SURGUI_TLS_KEY_PEM',
  'makeSurguiTestCertPEM',
  'ServeTLS(ln, "", "")',
  'TLSConfig'
)
foreach ($r in $RequiredPemTests) {
  if ($TestSection -notmatch [regex]::Escape($r)) {
    throw "Managed tests lack required PEM marker: $r. Refusing to build."
  }
}
$ForbiddenPemTests = @(
  'SURGUI_TLS_CERT_FILE',
  'SURGUI_TLS_KEY_FILE',
  'LoadX509KeyPair',
  'writeSurguiTestCertFiles',
  'CERT_FILE',
  'KEY_FILE'
)
foreach ($f in $ForbiddenPemTests) {
  if ($TestSection -match [regex]::Escape($f)) {
    throw "Managed tests contain forbidden file-based TLS marker: $f. Refusing to build."
  }
}

Write-Host 'Verifying store-scoped advisory state lock patch content...'
$StateLockGo = Join-Path $SrcDir 'cmd\state_store_lock.go'
$StateLockUnixGo = Join-Path $SrcDir 'cmd\state_store_lock_unix.go'
$StateLockWindowsGo = Join-Path $SrcDir 'cmd\state_store_lock_windows.go'
$StateOwnershipGo = Join-Path $SrcDir 'cmd\state_ownership.go'
$RestartHandoffUnixGo = Join-Path $SrcDir 'cmd\restart_handoff_unix.go'
$RestartHandoffWindowsGo = Join-Path $SrcDir 'cmd\restart_handoff_windows.go'
foreach ($requiredFile in @($StateLockGo, $StateLockUnixGo, $StateLockWindowsGo, $StateOwnershipGo, $RestartHandoffUnixGo, $RestartHandoffWindowsGo)) {
  if (-not (Test-Path -LiteralPath $requiredFile -PathType Leaf)) {
    throw "Store state lock patch file missing: $requiredFile. Refusing to build."
  }
}
foreach ($required in @(
  'const stateStoreLockFilename = ".surge-state.lock"',
  'ErrStateStoreInUse',
  'ErrStateStoreLockUnavailable',
  'func AcquireStateStoreLock',
  'validateStateStoreLayout',
  'isUnsafeStateReparse',
  'cooperating patched Surge',
  'not fenced by this lock'
)) {
  if (-not (Select-String -LiteralPath $StateLockGo -Pattern ([regex]::Escape($required)) -Quiet)) {
    throw "Store state lock patch lacks required marker: $required. Refusing to build."
  }
}
if (Select-String -LiteralPath $StateLockGo -Pattern 'os\.Remove' -Quiet) {
  throw 'Store state lock implementation must never unlink the lock file. Refusing to build.'
}
foreach ($required in @(
  'isUnsafeStateReparse',
  'validateStateRegularFile',
  'validateStateLockHandle'
)) {
  if (-not (Select-String -LiteralPath $StateLockUnixGo -Pattern ([regex]::Escape($required)) -Quiet)) {
    throw "Store state lock unix implementation lacks required marker: $required. Refusing to build."
  }
  if (-not (Select-String -LiteralPath $StateLockWindowsGo -Pattern ([regex]::Escape($required)) -Quiet)) {
    throw "Store state lock windows implementation lacks required marker: $required. Refusing to build."
  }
}
foreach ($required in @('O_NOFOLLOW', 'Nlink')) {
  if (-not (Select-String -LiteralPath $StateLockUnixGo -Pattern ([regex]::Escape($required)) -Quiet)) {
    throw "Store state lock unix implementation lacks required marker: $required. Refusing to build."
  }
}
foreach ($required in @('FILE_ATTRIBUTE_REPARSE_POINT', 'NumberOfLinks')) {
  if (-not (Select-String -LiteralPath $StateLockWindowsGo -Pattern ([regex]::Escape($required)) -Quiet)) {
    throw "Store state lock windows implementation lacks required marker: $required. Refusing to build."
  }
}
foreach ($required in @(
  'acquireLocalStateStoreOwnership',
  'acquireStateStoreLockWithRetry',
  'consumeRestartStateLockRetry',
  'restartStateLockRetryEnv',
  'restartStateLockRetryTimeout',
  'restartStateLockRetryInterval',
  '!errors.Is(err, ErrStateStoreInUse)',
  'makeLocalOwnershipRelease',
  'retainStateStoreLockUntilProcessExit',
  'ErrResetSettingsWithRemote',
  'store.CloseDB()'
)) {
  if (-not (Select-String -LiteralPath $StateOwnershipGo -Pattern ([regex]::Escape($required)) -Quiet)) {
    throw "State ownership helper lacks required marker: $required. Refusing to build."
  }
}
if (Select-String -LiteralPath $StateOwnershipGo -Pattern 'stateLock\.Release' -Quiet) {
  throw 'Daemon ownership helper must not explicitly release the state lock. Refusing to build.'
}
$DaemonRootGo = Join-Path $SrcDir 'cmd\root.go'
foreach ($required in @(
  'runRestartedProcess',
  'resolveHostTarget()',
  'ErrResetSettingsWithRemote'
)) {
  if (-not (Select-String -LiteralPath $DaemonRootGo -Pattern ([regex]::Escape($required)) -Quiet)) {
    throw "Daemon root lacks required marker: $required. Refusing to build."
  }
}
if ((Select-String -LiteralPath $DaemonRootGo -SimpleMatch 'awaitRestartHandoffOwnerExit' -Quiet) -or (Select-String -LiteralPath $RestartHandoffUnixGo -SimpleMatch 'awaitRestartHandoffOwnerExit' -Quiet) -or (Select-String -LiteralPath $RestartHandoffWindowsGo -SimpleMatch 'awaitRestartHandoffOwnerExit' -Quiet)) {
  throw 'Restart handoff owner-wait path must be removed. Refusing to build.'
}
foreach ($required in @('runRestartedProcess')) {
  if (-not (Select-String -LiteralPath $RestartHandoffUnixGo -Pattern ([regex]::Escape($required)) -Quiet)) {
    throw "Unix restart handoff lacks required marker: $required. Refusing to build."
  }
}
if (Select-String -LiteralPath $RestartHandoffUnixGo -SimpleMatch 'restartStateLockRetryEnv' -Quiet) {
  throw 'Unix restart exec must preserve its environment behavior. Refusing to build.'
}
foreach ($required in @('runRestartedProcess', 'restartStateLockRetryEnv', 'cmd.Start()')) {
  if (-not (Select-String -LiteralPath $RestartHandoffWindowsGo -Pattern ([regex]::Escape($required)) -Quiet)) {
    throw "Windows restart handoff lacks required marker: $required. Refusing to build."
  }
}
if (Select-String -LiteralPath $RestartHandoffWindowsGo -Pattern 'SURGUI_RESTART_PARENT_HANDLE|DuplicateHandle|AdditionalInheritedHandles|WaitForSingleObject|GetCurrentProcess' -Quiet) {
  throw 'Windows restart handoff must not pass or wait on process handles. Refusing to build.'
}
foreach ($daemonFile in @($DaemonRootGo, (Join-Path $SrcDir 'cmd\server.go'), (Join-Path $SrcDir 'cmd\root_http_server.go'))) {
  if (Select-String -LiteralPath $daemonFile -Pattern 'stateLock\.Release' -Quiet) {
    throw 'Daemon root must not explicitly release the state lock. Refusing to build.'
  }
}
if (Select-String -LiteralPath (Join-Path $SrcDir 'cmd\fetch_session.go') -Pattern 'storeLock\.Release' -Quiet) {
  throw 'Foreground fetch session must not explicitly release the state lock. Refusing to build.'
}

Write-Host 'Verifying attempt lifecycle fence patch content...'
$AttemptLifecycleGo = Join-Path $SrcDir 'internal\orchestrator\attempt_lifecycle.go'
$AttemptIdentityGo = Join-Path $SrcDir 'internal\store\attempt_identity.go'
foreach ($attemptFile in @($AttemptLifecycleGo, $AttemptIdentityGo)) {
  if (-not (Test-Path -LiteralPath $attemptFile -PathType Leaf)) {
    throw "Attempt lifecycle patch file missing: $attemptFile. Refusing to build."
  }
}
foreach ($required in @(
  'func (mgr *LifecycleManager) attemptIDUnavailable',
  'func (mgr *LifecycleManager) acquireAttemptAdmission',
  'func (mgr *LifecycleManager) attemptCheckResume',
  'func (mgr *LifecycleManager) processAttemptRemoval'
)) {
  if (-not (Select-String -LiteralPath $AttemptLifecycleGo -Pattern ([regex]::Escape($required)) -Quiet)) {
    throw "Attempt lifecycle patch lacks required marker: $required. Refusing to build."
  }
}
foreach ($required in @(
  'func AttemptIdentityState',
  'func AttemptIDUnavailable',
  'func BeginAttemptRetirement',
  'func DeleteDownloadStateRecord',
  'func CompleteAttemptRetirement',
  'func ConfirmAttemptRetirement'
)) {
  if (-not (Select-String -LiteralPath $AttemptIdentityGo -Pattern ([regex]::Escape($required)) -Quiet)) {
    throw "Durable attempt identity store lacks required marker: $required. Refusing to build."
  }
}
Write-Host 'Verifying admission checkpoint wiring (BeginAdmission wired; enqueue CommitAdmission DRAFT wired and unverified; narrow resumeOne admission guard wired; startup cleanup deferral guard wired; restart cleanup enforcement, marker resurrection, public API status mapping, and e2e remain NOT wired/NOT verified)...'
$AdmissionCommitGo = Join-Path $SrcDir 'internal\store\admission_commit.go'
$AdmissionCommitTestGo = Join-Path $SrcDir 'internal\store\admission_commit_test.go'
foreach ($admissionFile in @($AdmissionCommitGo, $AdmissionCommitTestGo)) {
  if (-not (Test-Path -LiteralPath $admissionFile -PathType Leaf)) {
    throw "Admission commit primitive file missing: $admissionFile. Refusing to build."
  }
}
foreach ($required in @(
  'AdmissionIntent',
  'AdmissionCommitted',
  'ErrAdmissionOutcomeUnknown',
  'func AdmissionState',
  'admissionStateLocked',
  'func BeginAdmission',
  'func CommitAdmission',
  'func IsAdmissionOutcomeUnknown',
  'atomicWrite'
)) {
  if (-not (Select-String -LiteralPath $AdmissionCommitGo -Pattern ([regex]::Escape($required)) -Quiet)) {
    throw "Admission commit primitive lacks required marker: $required. Refusing to build."
  }
}
if (Select-String -LiteralPath $AdmissionCommitGo -SimpleMatch 'os.Remove' -Quiet) {
  throw 'Admission commit primitive must never remove files. Refusing to build.'
}
$EventsGo = Join-Path $SrcDir 'internal\orchestrator\events.go'
foreach ($required in @(
  'mgr.attemptEventIsStale',
  'mgr.processAttemptRemoval',
  'renameArtifactNoReplace'
)) {
  if (-not (Select-String -LiteralPath $EventsGo -Pattern ([regex]::Escape($required)) -Quiet)) {
    throw "Lifecycle event worker lacks required marker: $required. Refusing to build."
  }
}
foreach ($forbidden in @('RemoveIncompleteFile', 'finalizeCompletedFile', 'renameCompletedFile')) {
  if (Select-String -LiteralPath $EventsGo -Pattern ([regex]::Escape($forbidden)) -Quiet) {
    throw "Lifecycle event worker retains forbidden file-removal marker: $forbidden. Refusing to build."
  }
}
foreach ($forbidden in @('RemoveIncompleteFile', 'os.Remove')) {
  if (Select-String -LiteralPath $AttemptLifecycleGo -Pattern ([regex]::Escape($forbidden)) -Quiet) {
    throw "Attempt lifecycle removal path retains file-unlink marker: $forbidden. Refusing to build."
  }
}
$SchedulerGo = Join-Path $SrcDir 'internal\scheduler\scheduler.go'
foreach ($required in @('func (p *Scheduler) RemovalSettled', 'func (p *Scheduler) SetWorkerDoneHookForTest', 'func (p *Scheduler) AddWithPreparationAndBeforeStart')) {
  if (-not (Select-String -LiteralPath $SchedulerGo -Pattern ([regex]::Escape($required)) -Quiet)) {
    throw "Scheduler lacks required settlement marker: $required. Refusing to build."
  }
}
foreach ($required in @('StopUnconfirmed', 'RemovalUnconfirmed')) {
  if (-not (Select-String -LiteralPath $SchedulerGo -Pattern ([regex]::Escape($required)) -Quiet) -or -not (Select-String -LiteralPath (Join-Path $SrcDir 'internal\orchestrator\pause_resume.go') -Pattern ([regex]::Escape($required)) -Quiet)) {
    throw "Scheduler/orchestrator lacks unconfirmed active removal marker: $required. Refusing to build."
  }
}
$ManagerGo = Join-Path $SrcDir 'internal\orchestrator\manager.go'
foreach ($required in @('acquireAttemptAdmission', 'attemptBeforeAdmissionHook', 'attemptIDUnavailable(cfg.ID)', 'store.BeginAdmission(cfg.ID)', 'working reservation was retained')) {
  if (-not (Select-String -LiteralPath $ManagerGo -Pattern ([regex]::Escape($required)) -Quiet)) {
    throw "Enqueue admission lacks required marker: $required. Refusing to build."
  }
}
$PauseResumeGo = Join-Path $SrcDir 'internal\orchestrator\pause_resume.go'
foreach ($required in @('attemptCheckResume', 'attemptResumeAfterCheckHook', 'attemptPhaseRetiring', 'attemptPhaseRemovalPending', 'store.ConfirmAttemptRetirement', 'resumeAdmissionGuard', 'store.AdmissionState(id)')) {
  if (-not (Select-String -LiteralPath $PauseResumeGo -Pattern ([regex]::Escape($required)) -Quiet)) {
    throw "Resume/cancel lifecycle lacks required marker: $required. Refusing to build."
  }
}
$EventBusGo = Join-Path $SrcDir 'internal\orchestrator\event_bus.go'
if (-not (Select-String -LiteralPath $EventBusGo -Pattern ([regex]::Escape('func (bus *EventBus) PublishContext')) -Quiet) -or -not (Select-String -LiteralPath $ManagerGo -Pattern ([regex]::Escape('AddWithPreparationAndBeforeStart')) -Quiet)) {
  throw 'Bounded attempt event ordering or publication markers missing. Refusing to build.'
}
if (-not (Select-String -LiteralPath (Join-Path $SrcDir 'internal\store\state.go') -Pattern ([regex]::Escape('ErrMetadataWriteUnconfirmed')) -Quiet)) {
  throw 'Metadata-write uncertainty marker missing. Refusing to build.'
}
foreach ($required in @('ErrStartupCleanupDeferred', 'startupCleanupAdmissionGuardLocked', 'deferStartupCleanup')) {
  if (-not (Select-String -LiteralPath (Join-Path $SrcDir 'internal\store\state.go') -Pattern ([regex]::Escape($required)) -Quiet)) {
    throw "Startup cleanup admission safety marker missing: $required. Refusing to build."
  }
}
Write-Host 'Verifying admission-managed startup selection wiring and privacy...'
$StartupCmdTestGo = Join-Path $SrcDir 'cmd\startup_selection_test.go'
$StartupTuiTestGo = Join-Path $SrcDir 'internal\tui\startup_selection_test.go'
foreach ($startupTestFile in @($StartupCmdTestGo, $StartupTuiTestGo)) {
  if (-not (Test-Path -LiteralPath $startupTestFile -PathType Leaf)) {
    throw "Startup selection test file missing: $startupTestFile. Refusing to build."
  }
}
foreach ($required in @('admission_managed,omitempty', 'scheduler_member,omitempty', 'ShouldAutoResumeAtStartup', 'AdmissionManaged *bool', 'SchedulerMember *bool')) {
  if (-not (Select-String -LiteralPath (Join-Path $SrcDir 'internal\types\models.go') -Pattern ([regex]::Escape($required)) -Quiet)) {
    throw "Admission provenance or scheduler membership status field lacks required marker: $required. Refusing to build."
  }
}
foreach ($required in @('admissionManagedPointer', 'AdmissionManaged = admissionManagedPointer', 'schedulerMemberPointer', 'schedulerMemberPointer(true)', 'schedulerMemberPointer(false)', 'ErrDownloadListUnavailable', 'sanitizeDownloadListError')) {
  if (-not (Select-String -LiteralPath (Join-Path $SrcDir 'internal\service\local_service.go') -Pattern ([regex]::Escape($required)) -Quiet)) {
    throw "Local service provenance or scheduler membership mapping lacks required marker: $required. Refusing to build."
  }
}
if (-not (Select-String -LiteralPath (Join-Path $SrcDir 'cmd\root_startup.go') -Pattern ([regex]::Escape('types.ShouldAutoResumeAtStartup')) -Quiet)) {
  throw 'Server startup selection lacks admission-managed policy marker. Refusing to build.'
}
foreach ($required in @('ShouldAutoResumeAtStartup', 'startupResumeIDs', 'startupResumeCmd', 'downloadModelFromLiveStatus', 'SchedulerMember != nil', 's.SchedulerMember != nil && !*s.SchedulerMember', 's.SchedulerMember != nil && *s.SchedulerMember', 'schedulerMembershipUnknown', 'QueuedSchedulerUnconfirmedMessage')) {
  if (-not (Select-String -LiteralPath (Join-Path $SrcDir 'internal\tui\model.go') -Pattern ([regex]::Escape($required)) -Quiet)) {
    throw "TUI startup selection lacks required marker: $required. Refusing to build."
  }
}
$TuiUpdateEventsGo = Join-Path $SrcDir 'internal\tui\update_events.go'
if (-not (Select-String -LiteralPath $TuiUpdateEventsGo -SimpleMatch 'downloadModelFromLiveStatus' -Quiet)) {
  throw 'TUI resync lacks live status mapping marker. Refusing to build.'
}
$TuiUpdateDashboardGo = Join-Path $SrcDir 'internal\tui\update_dashboard.go'
if (-not (Select-String -LiteralPath $TuiUpdateDashboardGo -SimpleMatch 'd.schedulerMembershipUnknown' -Quiet)) {
  throw 'TUI manual toggle lacks unknown-membership guard marker. Refusing to build.'
}
if (Select-String -LiteralPath $TuiUpdateEventsGo -SimpleMatch 'downloadModelFromStatus' -Quiet) {
  throw 'TUI resync still uses startup selector mapping. Refusing to build.'
}
foreach ($required in @('loadRemoteStartupStatuses', 'newRemoteRootModel')) {
  if (-not (Select-String -LiteralPath (Join-Path $SrcDir 'cmd\connect.go') -Pattern ([regex]::Escape($required)) -Quiet)) {
    throw "Remote startup connection lacks required marker: $required. Refusing to build."
  }
}
if (Select-String -LiteralPath (Join-Path $SrcDir 'cmd\connect.go') -SimpleMatch 'remoteStartupProvenanceError' -Quiet) {
  throw 'Remote startup connection still rejects missing provenance. Refusing to build.'
}

$TestCleanSystemEnvNames = @('PATH', 'SystemRoot', 'SystemDrive', 'windir', 'ComSpec', 'PATHEXT', 'GOROOT')
$TestCleanEnv = @{
  'HOME'              = $RunUserHome
  'USERPROFILE'       = $RunUserHome
  'APPDATA'           = $RunAppData
  'LOCALAPPDATA'      = $RunLocalAppData
  'XDG_CONFIG_HOME'   = $RunXdgConfig
  'XDG_STATE_HOME'    = $RunXdgState
  'XDG_DATA_HOME'     = $RunXdgData
  'XDG_CACHE_HOME'    = $RunXdgCache
  'XDG_RUNTIME_DIR'   = $RunXdgRuntime
  'XDG_CONFIG_DIRS'   = $RunXdgConfigDirs
  'XDG_DATA_DIRS'     = $RunXdgDataDirs
  'TEMP'              = $SandboxTmp
  'TMP'               = $SandboxTmp
  'TMPDIR'            = $SandboxTmp
  'GOTMPDIR'          = $GoTmp
  'GOCACHE'           = $GoCache
  'GOMODCACHE'        = $GoModCache
  'GOPATH'            = $GoPathDir
  'GOFLAGS'           = '-trimpath'
  'GOTOOLCHAIN'       = 'local'
  'CGO_ENABLED'       = '0'
  'GOMAXPROCS'        = '2'
  'GOMEMLIMIT'        = '2GiB'
  'LANG'              = 'C'
  'LC_ALL'            = 'C'
}
$TestLogCap = 1048576
function Set-SurguiTestCleanEnvironment {
  param([System.Diagnostics.ProcessStartInfo]$ProcessInfo)
  $useEnvDict = ($ProcessInfo.PSObject.Properties.Name -contains 'Environment')
  if ($useEnvDict) { $ProcessInfo.Environment.Clear() } else { $ProcessInfo.EnvironmentVariables.Clear() }
  foreach ($n in $TestCleanSystemEnvNames) {
    $v = [System.Environment]::GetEnvironmentVariable($n, [System.EnvironmentVariableTarget]::Process)
    if (-not [string]::IsNullOrEmpty($v)) {
      if ($useEnvDict) { $ProcessInfo.Environment[$n] = $v } else { $ProcessInfo.EnvironmentVariables[$n] = $v }
    }
  }
  foreach ($k in $TestCleanEnv.Keys) {
    $v = [string]$TestCleanEnv[$k]
    if ($useEnvDict) { $ProcessInfo.Environment[$k] = $v } else { $ProcessInfo.EnvironmentVariables[$k] = $v }
  }
}
function Stop-SurguiCleanTestProcess {
  param([System.Diagnostics.Process]$Process)
  if ($null -eq $Process) { return $true }
  try {
    if (-not $Process.HasExited) {
      try {
        $Process.Kill($true)
      } catch {
        if (-not $Process.HasExited) { return $false }
      }
    }
    if (-not $Process.WaitForExit(5000)) { return $false }
    return $true
  } catch {
    return $false
  }
}
function Invoke-SurguiCleanGoTest {
  param(
    [string]$Label,
    [string]$Package,
    [string]$Pattern,
    [string]$ExtraEnvName = '',
    [string]$ExtraEnvValue = '',
    [int]$DeadlineMs = 600000
  )
  $psi = New-Object System.Diagnostics.ProcessStartInfo
  $psi.FileName = 'go'
  [void]$psi.ArgumentList.Add('test')
  [void]$psi.ArgumentList.Add('-p')
  [void]$psi.ArgumentList.Add('1')
  [void]$psi.ArgumentList.Add($Package)
  [void]$psi.ArgumentList.Add('-run')
  [void]$psi.ArgumentList.Add($Pattern)
  [void]$psi.ArgumentList.Add('-count=1')
  [void]$psi.ArgumentList.Add('-v')
  $psi.WorkingDirectory = $SrcDir
  $psi.UseShellExecute = $false
  $psi.RedirectStandardOutput = $true
  $psi.RedirectStandardError = $true
  $psi.CreateNoWindow = $true
  Set-SurguiTestCleanEnvironment $psi
  if (-not [string]::IsNullOrEmpty($ExtraEnvName)) {
    $useEnvDict = ($psi.PSObject.Properties.Name -contains 'Environment')
    if ($useEnvDict) { $psi.Environment[$ExtraEnvName] = $ExtraEnvValue } else { $psi.EnvironmentVariables[$ExtraEnvName] = $ExtraEnvValue }
  }
  $proc = $null
  try {
    $proc = [System.Diagnostics.Process]::Start($psi)
    if ($null -eq $proc) { throw "SURGUI_TEST_FAIL label=$Label enum=start_failed" }
    $outSb = [System.Text.StringBuilder]::new()
    $errSb = [System.Text.StringBuilder]::new()
    $outBuf = [char[]]::new(4096)
    $errBuf = [char[]]::new(4096)
    $outTask = $proc.StandardOutput.ReadAsync($outBuf, 0, $outBuf.Length)
    $errTask = $proc.StandardError.ReadAsync($errBuf, 0, $errBuf.Length)
    $outDone = $false
    $errDone = $false
    $captured = 0
    $overflow = $false
    $timedOut = $false
    $clock = [System.Diagnostics.Stopwatch]::StartNew()
    while (-not ($outDone -and $errDone)) {
      $pending = [System.Collections.Generic.List[System.Threading.Tasks.Task]]::new()
      if (-not $outDone) { [void]$pending.Add([System.Threading.Tasks.Task]$outTask) }
      if (-not $errDone) { [void]$pending.Add([System.Threading.Tasks.Task]$errTask) }
      $ready = [System.Threading.Tasks.Task]::WaitAny($pending.ToArray(), 50)
      if ($ready -ge 0) {
        $doneTask = $pending[$ready]
        if ((-not $outDone) -and [System.Object]::ReferenceEquals($doneTask, $outTask)) {
          $read = $outTask.GetAwaiter().GetResult()
          if ($read -le 0) {
            $outDone = $true
          } else {
            $remaining = $TestLogCap - $captured
            if ($read -gt $remaining) {
              $overflow = $true
              $take = $remaining
            } else {
              $take = $read
            }
            if ($take -gt 0) {
              [void]$outSb.Append($outBuf, 0, $take)
              $captured += $take
            }
            $outTask = $proc.StandardOutput.ReadAsync($outBuf, 0, $outBuf.Length)
          }
        } elseif ((-not $errDone) -and [System.Object]::ReferenceEquals($doneTask, $errTask)) {
          $read = $errTask.GetAwaiter().GetResult()
          if ($read -le 0) {
            $errDone = $true
          } else {
            $remaining = $TestLogCap - $captured
            if ($read -gt $remaining) {
              $overflow = $true
              $take = $remaining
            } else {
              $take = $read
            }
            if ($take -gt 0) {
              [void]$errSb.Append($errBuf, 0, $take)
              $captured += $take
            }
            $errTask = $proc.StandardError.ReadAsync($errBuf, 0, $errBuf.Length)
          }
        }
      }
      if ($clock.ElapsedMilliseconds -ge $DeadlineMs) {
        $timedOut = $true
        break
      }
    }
    if ($timedOut) {
      if (-not (Stop-SurguiCleanTestProcess $proc)) { throw "SURGUI_TEST_FAIL label=$Label enum=teardown_failed" }
      throw "SURGUI_TEST_FAIL label=$Label enum=timeout"
    }
    if (-not $proc.WaitForExit(5000)) {
      if (-not (Stop-SurguiCleanTestProcess $proc)) { throw "SURGUI_TEST_FAIL label=$Label enum=teardown_failed" }
      throw "SURGUI_TEST_FAIL label=$Label enum=timeout"
    }
    if ($overflow) { throw "SURGUI_TEST_FAIL label=$Label enum=output_cap_exceeded" }
    return [pscustomobject]@{
      ExitCode = $proc.ExitCode
      Output   = $outSb.ToString()
      Error    = $errSb.ToString()
    }
  } catch {
    if ($null -ne $proc) {
      if (-not (Stop-SurguiCleanTestProcess $proc)) { throw "SURGUI_TEST_FAIL label=$Label enum=teardown_failed" }
    }
    $message = $_.Exception.Message
    if ($message.StartsWith('SURGUI_TEST_FAIL label=')) { throw $message }
    throw "SURGUI_TEST_FAIL label=$Label enum=runner_error"
  }
}

function Write-SurguiCollisionFailedTestNames {
  param(
    [string]$Suite,
    [string[]]$AllowedNames,
    [string[]]$OutputLines
  )
  if (-not $CollisionFailedTestDiagnosticEnabled) { return }
  $failedCount = 0
  foreach ($name in $AllowedNames) {
    $pattern = '^--- FAIL: ' + [regex]::Escape($name) + ' \('
    $matched = $false
    foreach ($line in $OutputLines) {
      if ($line -cmatch $pattern) { $matched = $true; break }
    }
    if ($matched) {
      Write-Host "SURGUI_FAILED_TEST platform=windows suite=$Suite name=$name"
      $failedCount++
    }
  }
  Write-Host "SURGUI_FAILED_TEST_SUMMARY platform=windows suite=$Suite count=$failedCount"
  # These are output-record locations only, not asserted failure locations;
  # matched records may include non-failure logs.
  $linePrefix = $null
  switch ($Suite) {
    'collision_naming' { $linePrefix = 'collision-naming_test.go:' }
    'collision_api' { $linePrefix = 'collision-api_test.go:' }
  }
  $lineCount = 0
  if ($null -ne $linePrefix) {
    $seenLines = [System.Collections.Generic.HashSet[string]]::new([System.StringComparer]::Ordinal)
    $emittedLines = 0
    foreach ($line in $OutputLines) {
      if ($null -eq $line) { continue }
      $trimmed = $line.TrimStart()
      if (-not $trimmed.StartsWith($linePrefix, [System.StringComparison]::Ordinal)) { continue }
      $rest = $trimmed.Substring($linePrefix.Length)
      $lineMatch = [regex]::Match($rest, '^([0-9]{1,6}):')
      if (-not $lineMatch.Success) { continue }
      $lineNumber = $lineMatch.Groups[1].Value
      if (-not $seenLines.Add($lineNumber)) { continue }
      $lineCount++
      if ($emittedLines -lt 100) {
        Write-Host "SURGUI_TEST_LINE platform=windows suite=$Suite line=$lineNumber"
        $emittedLines++
      }
    }
  }
  Write-Host "SURGUI_TEST_LINE_SUMMARY platform=windows suite=$Suite count=$lineCount"
}

function Write-SurguiAdmissionCommitFailedTestDiagnostic {
  param(
    [string[]]$AllowedNames,
    [string[]]$OutputLines
  )
  if (-not $AdmissionCommitFailedTestDiagnosticEnabled) { return }
  $hasRun = $false
  foreach ($line in $OutputLines) {
    if ($null -eq $line) { continue }
    if ($line -cmatch '^=== RUN   ') { $hasRun = $true; break }
  }
  $compileFailed = -not $hasRun
  $failedCount = 0
  if (-not $compileFailed) {
    foreach ($name in $AllowedNames) {
      $pattern = '^--- FAIL: ' + [regex]::Escape($name) + ' \('
      foreach ($line in $OutputLines) {
        if ($null -eq $line) { continue }
        if ($line -cmatch $pattern) {
          Write-Host "SURGUI_STORE_FAIL platform=windows name=$name"
          $failedCount++
          break
        }
      }
    }
  }
  Write-Host "SURGUI_STORE_FAIL_SUMMARY platform=windows count=$failedCount"
  $lineCount = 0
  if ((-not $compileFailed) -and (-not [string]::IsNullOrEmpty([string]$AdmissionCommitTestGo)) -and (Test-Path -LiteralPath $AdmissionCommitTestGo -PathType Leaf)) {
    $allowedLineNumbers = [System.Collections.Generic.HashSet[int]]::new()
    $sourceLineNumber = 0
    try {
      foreach ($sourceLine in [System.IO.File]::ReadLines($AdmissionCommitTestGo)) {
        $sourceLineNumber++
        if ($sourceLineNumber -gt 999999) { break }
        if ($null -ne $sourceLine -and $sourceLine -cmatch '\.(Fatalf|Fatal|Errorf|Error|Logf|Log)\(') {
          [void]$allowedLineNumbers.Add($sourceLineNumber)
        }
      }
    }
    catch {
      $allowedLineNumbers.Clear()
      $lineCount = 0
    }
    if ($allowedLineNumbers.Count -gt 0) {
      $matchedLineNumbers = [System.Collections.Generic.SortedSet[int]]::new()
      $linePrefix = 'admission_commit_test.go:'
      foreach ($line in $OutputLines) {
        if ($null -eq $line) { continue }
        $trimmed = $line.TrimStart()
        if (-not $trimmed.StartsWith($linePrefix, [System.StringComparison]::Ordinal)) { continue }
        $rest = $trimmed.Substring($linePrefix.Length)
        $lineMatch = [regex]::Match($rest, '^([0-9]{1,6}):')
        if (-not $lineMatch.Success) { continue }
        $lineNumberText = $lineMatch.Groups[1].Value
        if ($lineNumberText.StartsWith('0', [System.StringComparison]::Ordinal)) { continue }
        $parsedLineNumber = 0
        if (-not [int]::TryParse($lineNumberText, [System.Globalization.NumberStyles]::None, [System.Globalization.CultureInfo]::InvariantCulture, [ref]$parsedLineNumber)) { continue }
        if (-not $allowedLineNumbers.Contains($parsedLineNumber)) { continue }
        [void]$matchedLineNumbers.Add($parsedLineNumber)
      }
      $lineCount = $matchedLineNumbers.Count
      $emittedLines = 0
      foreach ($matchedLineNumber in $matchedLineNumbers) {
        if ($emittedLines -lt 100) {
          $lineNumberText = $matchedLineNumber.ToString([System.Globalization.CultureInfo]::InvariantCulture)
          Write-Host "SURGUI_STORE_LINE platform=windows line=$lineNumberText"
          $emittedLines++
        }
      }
    }
  }
  Write-Host "SURGUI_STORE_LINE_SUMMARY platform=windows count=$lineCount"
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
# No raw source, path, message, or identifier is ever printed. Every fallible
# step of this diagnostic (output enumeration, Test-Path probing, source read,
# allowlist/match processing, record emission) runs inside one outer try/catch
# that swallows the exception without logging anything, so no raw exception
# text (which can embed an absolute path under ErrorActionPreference=Stop) can
# escape; any failure yields only the fixed count=0 summary. Compile failures
# and empty captures do the same.
function Write-SurguiStartupTuiLineDiagnostic {
  param(
    [string]$SourcePath,
    [string[]]$OutputLines
  )
  if (-not $StartupTuiLineDiagnosticEnabled) { return }
  $lineCount = 0
  try {
    $hasRun = $false
    foreach ($line in $OutputLines) {
      if ($null -eq $line) { continue }
      if ($line -cmatch '^=== RUN   ') { $hasRun = $true; break }
    }
    $compileFailed = -not $hasRun
    if ((-not $compileFailed) -and (-not [string]::IsNullOrEmpty([string]$SourcePath)) -and (Test-Path -LiteralPath $SourcePath -PathType Leaf)) {
      $allowedLineNumbers = [System.Collections.Generic.HashSet[int]]::new()
      $sourceLineNumber = 0
      try {
        foreach ($sourceLine in [System.IO.File]::ReadLines($SourcePath)) {
          $sourceLineNumber++
          if ($sourceLineNumber -gt 999999) { break }
          if ($null -eq $sourceLine) { continue }
          if ($sourceLine -cmatch '\.(Fatal|Fatalf|Error|Errorf)' -or
              $sourceLine -cmatch 'newTUIStartupMembershipFixture\(' -or
              $sourceLine -cmatch 'enqueueTUIStartupMembership\(' -or
              $sourceLine -cmatch 'waitStarted\(' -or
              $sourceLine -cmatch 'shutdownTUIStartupManagerBounded\(' -or
              $sourceLine -cmatch 'setupTestEnv\(') {
            [void]$allowedLineNumbers.Add($sourceLineNumber)
          }
        }
      }
      catch {
        $allowedLineNumbers.Clear()
      }
      if ($allowedLineNumbers.Count -gt 0) {
        $matchedLineNumbers = [System.Collections.Generic.SortedSet[int]]::new()
        $linePrefix = 'startup_selection_test.go:'
        foreach ($line in $OutputLines) {
          if ($null -eq $line) { continue }
          $trimmed = $line.TrimStart()
          if (-not $trimmed.StartsWith($linePrefix, [System.StringComparison]::Ordinal)) { continue }
          $rest = $trimmed.Substring($linePrefix.Length)
          $lineMatch = [regex]::Match($rest, '^([0-9]{1,6}):')
          if (-not $lineMatch.Success) { continue }
          $lineNumberText = $lineMatch.Groups[1].Value
          if ($lineNumberText.StartsWith('0', [System.StringComparison]::Ordinal)) { continue }
          $parsedLineNumber = 0
          if (-not [int]::TryParse($lineNumberText, [System.Globalization.NumberStyles]::None, [System.Globalization.CultureInfo]::InvariantCulture, [ref]$parsedLineNumber)) { continue }
          if (-not $allowedLineNumbers.Contains($parsedLineNumber)) { continue }
          [void]$matchedLineNumbers.Add($parsedLineNumber)
        }
        $lineCount = $matchedLineNumbers.Count
        $emittedLines = 0
        foreach ($matchedLineNumber in $matchedLineNumbers) {
          if ($emittedLines -lt 100) {
            $lineNumberText = $matchedLineNumber.ToString([System.Globalization.CultureInfo]::InvariantCulture)
            Write-Host "SURGUI_TUI_LINE platform=windows line=$lineNumberText"
            $emittedLines++
          }
        }
      }
    }
  }
  catch {
    # Swallow silently: never log or rethrow exception text (it can embed an
    # absolute path). $lineCount stays at whatever was safely computed (0 when
    # the failure occurred before matching completed).
  }
  Write-Host "SURGUI_TUI_LINE_SUMMARY platform=windows count=$lineCount"
}

Write-Host 'Copying collision naming regression test into staged orchestrator (no overwrite)...'
if (-not (Test-Path -LiteralPath $CollisionTest -PathType Leaf)) {
  throw "Collision naming test source missing: $CollisionTest. Refusing to build."
}
if (-not $CollisionTestDest.StartsWith($RunPrefix, [System.StringComparison]::OrdinalIgnoreCase)) {
  throw 'Collision naming test destination escaped per-run confinement. Refusing to build.'
}
if (Test-Path -LiteralPath $CollisionTestDest) {
  throw "Refusing to overwrite staged collision naming test: $CollisionTestDest. Refusing to build."
}
Copy-Item -LiteralPath $CollisionTest -Destination $CollisionTestDest -ErrorAction Stop
$CollisionSourceHash = (Get-FileHash -LiteralPath $CollisionTest -Algorithm SHA256).Hash
$CollisionDestHash = (Get-FileHash -LiteralPath $CollisionTestDest -Algorithm SHA256).Hash
if ($CollisionSourceHash -ne $CollisionDestHash) {
  throw "Staged collision naming test differs from source: $CollisionTestDest. Refusing to build."
}
$CollisionRunPattern = ''
foreach ($name in $CollisionTestNames) {
  if (-not (Select-String -LiteralPath $CollisionTestDest -Pattern ('func ' + $name + '\(t \*testing\.T\)') -Quiet)) {
    throw "Staged collision naming test lacks expected test: $name. Refusing to build."
  }
  if ($CollisionRunPattern -eq '') {
    $CollisionRunPattern = $name
  } else {
    $CollisionRunPattern = $CollisionRunPattern + '|' + $name
  }
}

Write-Host 'Copying collision API regression test into staged cmd (no overwrite)...'
if (-not (Test-Path -LiteralPath $CollisionAPITest -PathType Leaf)) {
  throw "Collision API test source missing: $CollisionAPITest. Refusing to build."
}
if (-not $CollisionAPITestDest.StartsWith($RunPrefix, [System.StringComparison]::OrdinalIgnoreCase)) {
  throw 'Collision API test destination escaped per-run confinement. Refusing to build.'
}
if (Test-Path -LiteralPath $CollisionAPITestDest) {
  throw "Refusing to overwrite staged collision API test: $CollisionAPITestDest. Refusing to build."
}
Copy-Item -LiteralPath $CollisionAPITest -Destination $CollisionAPITestDest -ErrorAction Stop
$CollisionAPISourceHash = (Get-FileHash -LiteralPath $CollisionAPITest -Algorithm SHA256).Hash
$CollisionAPIDestHash = (Get-FileHash -LiteralPath $CollisionAPITestDest -Algorithm SHA256).Hash
if ($CollisionAPISourceHash -ne $CollisionAPIDestHash) {
  throw "Staged collision API test differs from source: $CollisionAPITestDest. Refusing to build."
}
$CollisionAPIRunPattern = ''
foreach ($name in $CollisionAPITestNames) {
  if (-not (Select-String -LiteralPath $CollisionAPITestDest -Pattern ('func ' + $name + '\(t \*testing\.T\)') -Quiet)) {
    throw "Staged collision API test lacks expected test: $name. Refusing to build."
  }
  if ($CollisionAPIRunPattern -eq '') {
    $CollisionAPIRunPattern = $name
  } else {
    $CollisionAPIRunPattern = $CollisionAPIRunPattern + '|' + $name
  }
}

Write-Host 'Copying store-scoped advisory state lock regression test into staged cmd (no overwrite)...'
if (-not (Test-Path -LiteralPath $StateLockTest -PathType Leaf)) {
  throw 'SURGUI_STATE_LOCK_TEST_FAIL enum=source_missing'
}
if (-not $StateLockTestDest.StartsWith($RunPrefix, [System.StringComparison]::OrdinalIgnoreCase)) {
  throw 'SURGUI_STATE_LOCK_TEST_FAIL enum=destination_escaped'
}
if (Test-Path -LiteralPath $StateLockTestDest) {
  throw 'SURGUI_STATE_LOCK_TEST_FAIL enum=destination_exists'
}
try {
  Copy-Item -LiteralPath $StateLockTest -Destination $StateLockTestDest -ErrorAction Stop
  $StateLockSourceHash = (Get-FileHash -LiteralPath $StateLockTest -Algorithm SHA256 -ErrorAction Stop).Hash
  $StateLockDestHash = (Get-FileHash -LiteralPath $StateLockTestDest -Algorithm SHA256 -ErrorAction Stop).Hash
} catch {
  throw 'SURGUI_STATE_LOCK_TEST_FAIL enum=staging_copy_failed'
}
if ($StateLockSourceHash -ne $StateLockDestHash) {
  throw 'SURGUI_STATE_LOCK_TEST_FAIL enum=staging_copy_mismatch'
}
foreach ($name in $StateLockTestNames) {
  if (-not (Select-String -LiteralPath $StateLockTestDest -Pattern ('func ' + $name + '\(t \*testing\.T\)') -Quiet)) {
    throw 'SURGUI_STATE_LOCK_TEST_FAIL enum=expected_test_missing'
  }
}

Write-Host 'Checking gofmt on all patched Go sources and staged tests...'
$GofmtFiles = @(
  $HttpServerFile,
  $CmdTestFile,
  $SettingsFile,
  $StateLockGo,
  $StateLockUnixGo,
  $StateLockWindowsGo,
  $StateOwnershipGo,
  $RestartHandoffUnixGo,
  $RestartHandoffWindowsGo,
  $DaemonRootGo,
  (Join-Path $SrcDir 'cmd\server.go'),
  (Join-Path $SrcDir 'cmd\fetch_session.go'),
  (Join-Path $SrcDir 'cmd\http_api.go'),
  (Join-Path $SrcDir 'cmd\root_downloads.go'),
  (Join-Path $SrcDir 'cmd\root_startup.go'),
  (Join-Path $SrcDir 'cmd\rm.go'),
  (Join-Path $SrcDir 'cmd\connect.go'),
  (Join-Path $SrcDir 'cmd\startup_selection_test.go'),
  $AttemptLifecycleGo,
  $AttemptIdentityGo,
  $EventsGo,
  (Join-Path $SrcDir 'internal\orchestrator\event_bus.go'),
  $ManagerGo,
  $PauseResumeGo,
  $SchedulerGo,
  $AdmissionCommitGo,
  $AdmissionCommitTestGo,
  (Join-Path $SrcDir 'internal\store\db.go'),
  (Join-Path $SrcDir 'internal\store\state.go'),
  (Join-Path $SrcDir 'internal\store\sync_dir_unix.go'),
  (Join-Path $SrcDir 'internal\store\sync_dir_windows.go'),
  (Join-Path $SrcDir 'internal\types\errors.go'),
  (Join-Path $SrcDir 'internal\types\events.go'),
  (Join-Path $SrcDir 'internal\types\models.go'),
  (Join-Path $SrcDir 'internal\service\interface.go'),
  (Join-Path $SrcDir 'internal\service\local_service.go'),
  (Join-Path $SrcDir 'internal\service\local_service_test.go'),
  (Join-Path $SrcDir 'internal\service\remote_service.go'),
  (Join-Path $SrcDir 'internal\tui\model.go'),
  (Join-Path $SrcDir 'internal\tui\update_dashboard.go'),
  (Join-Path $SrcDir 'internal\tui\update_events.go'),
  (Join-Path $SrcDir 'internal\tui\startup_selection_test.go'),
  (Join-Path $SrcDir 'internal\orchestrator\removal_publication_test.go'),
  $CollisionTestDest,
  $CollisionAPITestDest,
  $StateLockTestDest
)
foreach ($gofmtFile in $GofmtFiles) {
  if (-not (Test-Path -LiteralPath $gofmtFile -PathType Leaf)) {
    throw "gofmt target missing after staging: $gofmtFile. Refusing to build."
  }
}
$GofmtOut = & gofmt -l $GofmtFiles 2>&1
$GofmtCode = $LASTEXITCODE
if ($GofmtCode -ne 0) {
  throw "gofmt execution failed with exit code $GofmtCode. Refusing to build."
}
$GofmtText = (($GofmtOut | ForEach-Object { "$_".Trim() } | Where-Object { $_ -ne '' }) -join "`n").Trim()
if ($GofmtText -ne '') {
  throw "Patched or staged file not gofmt-clean: $GofmtText. Refusing to build."
}

Write-Host 'Running managed + related Go tests (fail closed, clean env, bounded output)...'
$ManagedResult = Invoke-SurguiCleanGoTest -Label 'managed' -Package './cmd/' -Pattern 'TestSurguiManaged|TestFindAvailablePort|TestStartHTTPServer|TestBindServerListener'
if ($ManagedResult.ExitCode -ne 0) { throw "managed/related go test failed with exit code $($ManagedResult.ExitCode)" }

Write-Host 'Running collision naming regression tests (fail closed, clean env, bounded output)...'
$CollisionTestResult = Invoke-SurguiCleanGoTest -Label 'collision-naming' -Package './internal/orchestrator' -Pattern "^($CollisionRunPattern)$"
$CollisionTestExit = $CollisionTestResult.ExitCode
$CollisionTestOutput = @($CollisionTestResult.Output -split '\r?\n')
foreach ($name in $CollisionTestNames) {
  if (-not ($CollisionTestOutput | Select-String -SimpleMatch ('=== RUN   ' + $name) -Quiet)) {
    throw "collision naming go test did not run expected test: $name (zero-match guard). Refusing to build."
  }
}
if ($CollisionTestExit -ne 0) {
  Write-SurguiCollisionFailedTestNames -Suite 'collision_naming' -AllowedNames $CollisionTestNames -OutputLines $CollisionTestOutput
  throw "collision naming go test failed with exit code $CollisionTestExit"
}
foreach ($name in $AttemptOrchTestNames) {
  $runCount = @($CollisionTestOutput | Where-Object { $_.TrimEnd() -eq ('=== RUN   ' + $name) }).Count
  $passCount = @($CollisionTestOutput | Where-Object { $_.TrimEnd() -match ('^--- PASS: ' + [regex]::Escape($name) + ' \([0-9]+\.[0-9]+s\)$') }).Count
  $skipCount = @($CollisionTestOutput | Where-Object { $_.TrimEnd() -match ('^\s*--- SKIP: ' + [regex]::Escape($name) + '([/ ]|$)') }).Count
  if ($runCount -ne 1 -or $passCount -ne 1 -or $skipCount -ne 0) {
    throw "attempt lifecycle test selection mismatch for $name (run=$runCount pass=$passCount skip=$skipCount). Refusing to build."
  }
  Write-Host "SURGUI_ATTEMPT_TEST package=internal/orchestrator name=$name run=RUN pass=PASS skip=NONE"
}

Write-Host 'Running collision API regression tests (fail closed, clean env, bounded output)...'
$CollisionAPITestSystemRootValue = $env:SystemRoot
if ([string]::IsNullOrEmpty($CollisionAPITestSystemRootValue)) { throw 'collision API test requires parent SystemRoot. Refusing to build.' }
$CollisionAPITestResult = Invoke-SurguiCleanGoTest -Label 'collision-api' -Package './cmd' -Pattern "^($CollisionAPIRunPattern)$" -ExtraEnvName 'SURGUI_COLLISION_TEST_SYSTEM_ROOT' -ExtraEnvValue $CollisionAPITestSystemRootValue
$CollisionAPITestExit = $CollisionAPITestResult.ExitCode
$CollisionAPITestOutput = @($CollisionAPITestResult.Output -split '\r?\n')
foreach ($name in $CollisionAPITestNames) {
  if (-not ($CollisionAPITestOutput | Select-String -SimpleMatch ('=== RUN   ' + $name) -Quiet)) {
    throw "collision API go test did not run expected test: $name (zero-match guard). Refusing to build."
  }
}
if ($CollisionAPITestExit -ne 0) {
  Write-SurguiCollisionFailedTestNames -Suite 'collision_api' -AllowedNames $CollisionAPITestNames -OutputLines $CollisionAPITestOutput
  throw "collision API go test failed with exit code $CollisionAPITestExit"
}
foreach ($name in $AttemptAPITestNames) {
  $runCount = @($CollisionAPITestOutput | Where-Object { $_.TrimEnd() -eq ('=== RUN   ' + $name) }).Count
  $passCount = @($CollisionAPITestOutput | Where-Object { $_.TrimEnd() -match ('^--- PASS: ' + [regex]::Escape($name) + ' \([0-9]+\.[0-9]+s\)$') }).Count
  $skipCount = @($CollisionAPITestOutput | Where-Object { $_.TrimEnd() -match ('^\s*--- SKIP: ' + [regex]::Escape($name) + '([/ ]|$)') }).Count
  if ($runCount -ne 1 -or $passCount -ne 1 -or $skipCount -ne 0) {
    throw "attempt lifecycle API selection mismatch for $name (run=$runCount pass=$passCount skip=$skipCount). Refusing to build."
  }
  Write-Host "SURGUI_ATTEMPT_TEST package=cmd name=$name run=RUN pass=PASS skip=NONE"
}

Write-Host 'Running admission storage primitive and enqueue intent checkpoint tests (bounded, fail closed)...'
$AdmissionCommitRunPattern = ($AdmissionCommitTestNames -join '|')
$AdmissionCommitResult = Invoke-SurguiCleanGoTest -Label 'admission-commit' -Package './internal/store' -Pattern "^($AdmissionCommitRunPattern)$"
$AdmissionCommitExit = $AdmissionCommitResult.ExitCode
$AdmissionCommitOutput = @($AdmissionCommitResult.Output -split '\r?\n')
if ($AdmissionCommitExit -ne 0) {
  Write-SurguiAdmissionCommitFailedTestDiagnostic -AllowedNames $AdmissionCommitTestNames -OutputLines $AdmissionCommitOutput
}
$AdmissionCommitSkipLines = @($AdmissionCommitOutput | Where-Object { $_.TrimEnd() -match '^\s*--- SKIP: ' })
if ($AdmissionCommitSkipLines.Count -ne 0) {
  throw 'admission commit store test reported an explicit capability skip (including unavailable Windows symlink privilege); no-skip gate fails closed. Refusing to build.'
}
foreach ($name in $AdmissionCommitTestNames) {
  if (-not ($AdmissionCommitOutput | Select-String -SimpleMatch ('=== RUN   ' + $name) -Quiet)) {
    throw "admission commit store go test did not run expected test: $name (zero-match guard). Refusing to build."
  }
}
if ($AdmissionCommitExit -ne 0) { throw "admission commit store go test failed with exit code $AdmissionCommitExit" }
foreach ($name in $AdmissionCommitTestNames) {
  $runCount = @($AdmissionCommitOutput | Where-Object { $_.TrimEnd() -eq ('=== RUN   ' + $name) }).Count
  $passCount = @($AdmissionCommitOutput | Where-Object { $_.TrimEnd() -match ('^--- PASS: ' + [regex]::Escape($name) + ' \([0-9]+\.[0-9]+s\)$') }).Count
  $skipCount = @($AdmissionCommitOutput | Where-Object { $_.TrimEnd() -match ('^\s*--- SKIP: ' + [regex]::Escape($name) + '( |$)') }).Count
  if ($runCount -ne 1 -or $passCount -ne 1 -or $skipCount -ne 0) {
    throw "admission commit store test selection mismatch for $name (run=$runCount pass=$passCount skip=$skipCount). Refusing to build."
  }
  Write-Host "SURGUI_ADMISSION_COMMIT_TEST package=internal/store name=$name run=RUN pass=PASS skip=NONE"
}

Write-Host 'Running local download service membership and store-failure tests (bounded, fail closed)...'
$StartupServiceTestGo = Join-Path $SrcDir 'internal\service\local_service_test.go'
if (-not (Test-Path -LiteralPath $StartupServiceTestGo -PathType Leaf)) {
  throw "Startup service test file missing: $StartupServiceTestGo. Refusing to build."
}
foreach ($name in $StartupServiceTestNames) {
  if (-not (Select-String -LiteralPath $StartupServiceTestGo -Pattern ('func ' + $name + '\(t \*testing\.T\)') -Quiet)) {
    throw "Startup service test source lacks expected test: $name. Refusing to build."
  }
}
$StartupServiceRunPattern = ($StartupServiceTestNames -join '|')
$StartupServiceResult = Invoke-SurguiCleanGoTest -Label 'startup-service' -Package './internal/service' -Pattern "^($StartupServiceRunPattern)$"
$StartupServiceOutput = @($StartupServiceResult.Output -split '\r?\n')
if (@($StartupServiceOutput | Where-Object { $_.TrimEnd() -match '^\s*--- SKIP: ' }).Count -ne 0) {
  throw 'startup service test reported an explicit skip; no-skip gate fails closed. Refusing to build.'
}
foreach ($name in $StartupServiceTestNames) {
  if (-not ($StartupServiceOutput | Select-String -SimpleMatch ('=== RUN   ' + $name) -Quiet)) {
    throw "startup service go test did not run expected test: $name (zero-match guard). Refusing to build."
  }
}
if ($StartupServiceResult.ExitCode -ne 0) { throw "startup service go test failed with exit code $($StartupServiceResult.ExitCode)" }
foreach ($name in $StartupServiceTestNames) {
  $runCount = @($StartupServiceOutput | Where-Object { $_.TrimEnd() -eq ('=== RUN   ' + $name) }).Count
  $passCount = @($StartupServiceOutput | Where-Object { $_.TrimEnd() -match ('^--- PASS: ' + [regex]::Escape($name) + ' \([0-9]+\.[0-9]+s\)$') }).Count
  $skipCount = @($StartupServiceOutput | Where-Object { $_.TrimEnd() -match ('^\s*--- SKIP: ' + [regex]::Escape($name) + '( |$)') }).Count
  if ($runCount -ne 1 -or $passCount -ne 1 -or $skipCount -ne 0) {
    throw "startup service test selection mismatch for $name (run=$runCount pass=$passCount skip=$skipCount). Refusing to build."
  }
  Write-Host "SURGUI_STARTUP_SELECTION_TEST package=internal/service name=$name run=RUN pass=PASS skip=NONE"
}

Write-Host 'Running admission-managed startup selection tests (cmd, bounded, fail closed)...'
$StartupCmdSystemRootValue = $env:SystemRoot
if ([string]::IsNullOrEmpty($StartupCmdSystemRootValue)) { throw 'startup cmd test requires parent SystemRoot. Refusing to build.' }
$StartupCmdRunPattern = ($StartupCmdTestNames -join '|')
$StartupCmdResult = Invoke-SurguiCleanGoTest -Label 'startup-cmd' -Package './cmd' -Pattern "^($StartupCmdRunPattern)$" -ExtraEnvName 'SURGUI_COLLISION_TEST_SYSTEM_ROOT' -ExtraEnvValue $StartupCmdSystemRootValue
$StartupCmdOutput = @($StartupCmdResult.Output -split '\r?\n')
if (@($StartupCmdOutput | Where-Object { $_.TrimEnd() -match '^\s*--- SKIP: ' }).Count -ne 0) {
  throw 'startup cmd test reported an explicit skip; no-skip gate fails closed. Refusing to build.'
}
foreach ($name in $StartupCmdTestNames) {
  if (-not ($StartupCmdOutput | Select-String -SimpleMatch ('=== RUN   ' + $name) -Quiet)) {
    throw "startup cmd go test did not run expected test: $name (zero-match guard). Refusing to build."
  }
}
if ($StartupCmdResult.ExitCode -ne 0) { throw "startup cmd go test failed with exit code $($StartupCmdResult.ExitCode)" }
foreach ($name in $StartupCmdTestNames) {
  $runCount = @($StartupCmdOutput | Where-Object { $_.TrimEnd() -eq ('=== RUN   ' + $name) }).Count
  $passCount = @($StartupCmdOutput | Where-Object { $_.TrimEnd() -match ('^--- PASS: ' + [regex]::Escape($name) + ' \([0-9]+\.[0-9]+s\)$') }).Count
  $skipCount = @($StartupCmdOutput | Where-Object { $_.TrimEnd() -match ('^\s*--- SKIP: ' + [regex]::Escape($name) + '( |$)') }).Count
  if ($runCount -ne 1 -or $passCount -ne 1 -or $skipCount -ne 0) {
    throw "startup cmd test selection mismatch for $name (run=$runCount pass=$passCount skip=$skipCount). Refusing to build."
  }
  Write-Host "SURGUI_STARTUP_SELECTION_TEST package=cmd name=$name run=RUN pass=PASS skip=NONE"
}

Write-Host 'Running admission-managed startup selection tests (TUI, bounded, fail closed)...'
$StartupTuiRunPattern = ($StartupTuiTestNames -join '|')
$StartupTuiResult = Invoke-SurguiCleanGoTest -Label 'startup-tui' -Package './internal/tui' -Pattern "^($StartupTuiRunPattern)$"
$StartupTuiOutput = @($StartupTuiResult.Output -split '\r?\n')
if ($StartupTuiResult.ExitCode -ne 0) {
  Write-SurguiStartupTuiLineDiagnostic -SourcePath $StartupTuiTestGo -OutputLines $StartupTuiOutput
}
if (@($StartupTuiOutput | Where-Object { $_.TrimEnd() -match '^\s*--- SKIP: ' }).Count -ne 0) {
  throw 'startup TUI test reported an explicit skip; no-skip gate fails closed. Refusing to build.'
}
foreach ($name in $StartupTuiTestNames) {
  if (-not ($StartupTuiOutput | Select-String -SimpleMatch ('=== RUN   ' + $name) -Quiet)) {
    throw "startup TUI go test did not run expected test: $name (zero-match guard). Refusing to build."
  }
}
if ($StartupTuiResult.ExitCode -ne 0) { throw "startup TUI go test failed with exit code $($StartupTuiResult.ExitCode)" }
foreach ($name in $StartupTuiTestNames) {
  $runCount = @($StartupTuiOutput | Where-Object { $_.TrimEnd() -eq ('=== RUN   ' + $name) }).Count
  $passCount = @($StartupTuiOutput | Where-Object { $_.TrimEnd() -match ('^--- PASS: ' + [regex]::Escape($name) + ' \([0-9]+\.[0-9]+s\)$') }).Count
  $skipCount = @($StartupTuiOutput | Where-Object { $_.TrimEnd() -match ('^\s*--- SKIP: ' + [regex]::Escape($name) + '( |$)') }).Count
  if ($runCount -ne 1 -or $passCount -ne 1 -or $skipCount -ne 0) {
    throw "startup TUI test selection mismatch for $name (run=$runCount pass=$passCount skip=$skipCount). Refusing to build."
  }
  Write-Host "SURGUI_STARTUP_SELECTION_TEST package=internal/tui name=$name run=RUN pass=PASS skip=NONE"
}
foreach ($name in $StartupTuiMandatorySubtests) {
  $shortName = $name.Substring($name.LastIndexOf('/') + 1)
  if (-not (Select-String -LiteralPath $StartupTuiTestGo -SimpleMatch ('"' + $shortName + '"') -Quiet)) {
    throw "Startup TUI test source lacks expected mandatory subtest: $name. Refusing to build."
  }
  $runCount = @($StartupTuiOutput | Where-Object { $_.TrimEnd() -eq ('=== RUN   ' + $name) }).Count
  $passCount = @($StartupTuiOutput | Where-Object { $_.TrimEnd() -match ('^\s*--- PASS: ' + [regex]::Escape($name) + ' \([0-9]+\.[0-9]+s\)$') }).Count
  $skipCount = @($StartupTuiOutput | Where-Object { $_.TrimEnd() -match ('^\s*--- SKIP: ' + [regex]::Escape($name) + '( |$)') }).Count
  if ($runCount -ne 1 -or $passCount -ne 1 -or $skipCount -ne 0) {
    throw "startup TUI mandatory subtest selection mismatch for $name (run=$runCount pass=$passCount skip=$skipCount). Refusing to build."
  }
  Write-Host "SURGUI_STARTUP_SELECTION_TEST package=internal/tui subtest=$name run=RUN pass=PASS skip=NONE"
}

Write-Host 'SURGUI_ADMISSION_CHECKPOINT begin_wired=YES commit_wired=DRAFT resume_guard_wired=YES startup_cleanup_deferral_wired=YES restart_resume_wired=NO api_status_mapping_wired=NO e2e_tests=NO whole_protocol_safe=NO startup_selection_wired=YES'

# The canonical junction test and real-process fixture are intentionally not
# invoked in this production Windows build gate: they can spawn child
# processes, and whole process-tree/parent-child teardown cannot be guaranteed
# on ephemeral Actions without unverified bespoke kill logic. The test file is
# retained intact in the source tree. Exactly the five selected no-child
# in-process tests are compiled ahead of execution (`go test -c` to a private
# staged executable) and then run by invoking that test binary directly.
# Compile may spawn tools: it relies on the existing per-job Actions timeout as
# its outer fallback and its process-tree teardown is NOT independently
# verified. Compile and test both start from a cleared child environment with
# only the minimal allowlist below (no inherited CI secrets). The direct test
# process has a bounded wall-clock deadline, kill/wait of the actual Process
# handle before reporting, and strictly capped in-memory capture parsed but
# never emitted as raw logs. Windows actual full TUI restart and real
# cross-process ownership are UNVERIFIED here, not a full safety pass.
if ($StateLockTestNames.Count -ne 5) {
  throw 'SURGUI_STATE_LOCK_TEST_FAIL enum=test_count_mismatch'
}
$StateLockSystemEnvNames = @('PATH', 'SystemRoot', 'SystemDrive', 'windir', 'ComSpec', 'PATHEXT', 'GOROOT')
$StateLockEnv = @{
  'HOME'              = $RunUserHome
  'USERPROFILE'       = $RunUserHome
  'APPDATA'           = $RunAppData
  'LOCALAPPDATA'      = $RunLocalAppData
  'XDG_CONFIG_HOME'   = $RunXdgConfig
  'XDG_STATE_HOME'    = $RunXdgState
  'XDG_DATA_HOME'     = $RunXdgData
  'XDG_CACHE_HOME'    = $RunXdgCache
  'XDG_RUNTIME_DIR'   = $RunXdgRuntime
  'XDG_CONFIG_DIRS'   = $RunXdgConfigDirs
  'XDG_DATA_DIRS'     = $RunXdgDataDirs
  'TEMP'              = $SandboxTmp
  'TMP'               = $SandboxTmp
  'TMPDIR'            = $SandboxTmp
  'GOTMPDIR'          = $GoTmp
  'GOCACHE'           = $GoCache
  'GOMODCACHE'        = $GoModCache
  'GOPATH'            = $GoPathDir
  'GOFLAGS'           = '-trimpath'
  'GOTOOLCHAIN'       = 'local'
  'GOPROXY'           = 'off'
  'GOSUMDB'           = 'off'
  'CGO_ENABLED'       = '0'
  'GOMAXPROCS'        = '2'
  'GOMEMLIMIT'        = '2GiB'
}
function Set-SurguiStateLockCleanEnvironment {
  param([System.Diagnostics.ProcessStartInfo]$ProcessInfo)
  $useEnvDict = ($ProcessInfo.PSObject.Properties.Name -contains 'Environment')
  if ($useEnvDict) { $ProcessInfo.Environment.Clear() } else { $ProcessInfo.EnvironmentVariables.Clear() }
  foreach ($n in $StateLockSystemEnvNames) {
    $v = [System.Environment]::GetEnvironmentVariable($n, [System.EnvironmentVariableTarget]::Process)
    if (-not [string]::IsNullOrEmpty($v)) {
      if ($useEnvDict) { $ProcessInfo.Environment[$n] = $v } else { $ProcessInfo.EnvironmentVariables[$n] = $v }
    }
  }
  foreach ($k in $StateLockEnv.Keys) {
    $v = [string]$StateLockEnv[$k]
    if ($useEnvDict) { $ProcessInfo.Environment[$k] = $v } else { $ProcessInfo.EnvironmentVariables[$k] = $v }
  }
}

Write-Host 'Compiling store-scoped advisory state lock test binary (private staged executable; Actions job timeout is outer fallback)...'
try {
  $StateLockCompilePsi = New-Object System.Diagnostics.ProcessStartInfo
  $StateLockCompilePsi.FileName = 'go'
  [void]$StateLockCompilePsi.ArgumentList.Add('test')
  [void]$StateLockCompilePsi.ArgumentList.Add('-c')
  [void]$StateLockCompilePsi.ArgumentList.Add('-o')
  [void]$StateLockCompilePsi.ArgumentList.Add($StateLockTestBin)
  [void]$StateLockCompilePsi.ArgumentList.Add('./cmd')
  $StateLockCompilePsi.WorkingDirectory = $SrcDir
  $StateLockCompilePsi.UseShellExecute = $false
  $StateLockCompilePsi.RedirectStandardOutput = $true
  $StateLockCompilePsi.RedirectStandardError = $true
  $StateLockCompilePsi.CreateNoWindow = $true
  Set-SurguiStateLockCleanEnvironment $StateLockCompilePsi
  $StateLockCompileProcess = [System.Diagnostics.Process]::Start($StateLockCompilePsi)
  if ($null -eq $StateLockCompileProcess) {
    throw 'SURGUI_STATE_LOCK_TEST_FAIL enum=compile_failed'
  }
  # Discard compile output without retaining or emitting raw bytes.
  $StateLockCompileOutDiscard = $StateLockCompileProcess.StandardOutput.BaseStream.CopyToAsync([System.IO.Stream]::Null)
  $StateLockCompileErrDiscard = $StateLockCompileProcess.StandardError.BaseStream.CopyToAsync([System.IO.Stream]::Null)
  $StateLockCompileProcess.WaitForExit()
  if ($StateLockCompileProcess.ExitCode -ne 0) {
    throw 'SURGUI_STATE_LOCK_TEST_FAIL enum=compile_failed'
  }
} catch {
  $StateLockCompileMessage = $_.Exception.Message
  if ($StateLockCompileMessage.StartsWith('SURGUI_STATE_LOCK_TEST_FAIL enum=')) {
    throw $StateLockCompileMessage
  }
  throw 'SURGUI_STATE_LOCK_TEST_FAIL enum=compile_failed'
}
if (-not (Test-Path -LiteralPath $StateLockTestBin -PathType Leaf)) {
  throw 'SURGUI_STATE_LOCK_TEST_FAIL enum=compile_missing'
}

function Stop-SurguiStateLockTestProcess {
  param([System.Diagnostics.Process]$Process)
  if ($null -eq $Process) { return $true }
  try {
    if (-not $Process.HasExited) {
      try {
        $Process.Kill($true)
      } catch {
        if (-not $Process.HasExited) { return $false }
      }
    }
    if (-not $Process.WaitForExit(5000)) { return $false }
    return $true
  } catch {
    return $false
  }
}

Write-Host 'Running store-scoped advisory state lock in-process tests (direct test binary, bounded, fail closed)...'
$StateLockRunPattern = ($StateLockTestNames -join '|')
$StateLockDeadlineMs = 240000
$StateLockTestLogCap = 65536
$StateLockProcess = $null
try {
  $StateLockPsi = New-Object System.Diagnostics.ProcessStartInfo
  $StateLockPsi.FileName = $StateLockTestBin
  [void]$StateLockPsi.ArgumentList.Add('-test.run')
  [void]$StateLockPsi.ArgumentList.Add('^(' + $StateLockRunPattern + ')$')
  [void]$StateLockPsi.ArgumentList.Add('-test.v')
  [void]$StateLockPsi.ArgumentList.Add('-test.count=1')
  [void]$StateLockPsi.ArgumentList.Add('-test.timeout=180s')
  $StateLockPsi.WorkingDirectory = $SrcDir
  $StateLockPsi.UseShellExecute = $false
  $StateLockPsi.RedirectStandardOutput = $true
  $StateLockPsi.RedirectStandardError = $true
  $StateLockPsi.CreateNoWindow = $true

  # Start from an empty child environment so CI secrets are never inherited.
  # Only the explicit non-secret allowlist is copied in, and isolated
  # HOME/APPDATA/USERPROFILE/TEMP/XDG/cache locations plus Go runtime/toolchain
  # flags are set before the direct test process starts.
  Set-SurguiStateLockCleanEnvironment $StateLockPsi

  $StateLockProcess = [System.Diagnostics.Process]::Start($StateLockPsi)
  if ($null -eq $StateLockProcess) {
    throw 'SURGUI_STATE_LOCK_TEST_FAIL enum=start_failed'
  }

  $StateLockOut = [System.Text.StringBuilder]::new()
  $StateLockErr = [System.Text.StringBuilder]::new()
  $StateLockOutBuf = [char[]]::new(4096)
  $StateLockErrBuf = [char[]]::new(4096)
  $StateLockOutTask = $StateLockProcess.StandardOutput.ReadAsync($StateLockOutBuf, 0, $StateLockOutBuf.Length)
  $StateLockErrTask = $StateLockProcess.StandardError.ReadAsync($StateLockErrBuf, 0, $StateLockErrBuf.Length)
  $StateLockOutDone = $false
  $StateLockErrDone = $false
  $StateLockCaptured = 0
  $StateLockOverflow = $false
  $StateLockTimedOut = $false
  $StateLockClock = [System.Diagnostics.Stopwatch]::StartNew()

  while (-not ($StateLockOutDone -and $StateLockErrDone)) {
    $StateLockPending = [System.Collections.Generic.List[System.Threading.Tasks.Task]]::new()
    if (-not $StateLockOutDone) { [void]$StateLockPending.Add([System.Threading.Tasks.Task]$StateLockOutTask) }
    if (-not $StateLockErrDone) { [void]$StateLockPending.Add([System.Threading.Tasks.Task]$StateLockErrTask) }
    $StateLockReady = [System.Threading.Tasks.Task]::WaitAny($StateLockPending.ToArray(), 50)
    if ($StateLockReady -ge 0) {
      $StateLockDoneTask = $StateLockPending[$StateLockReady]
      if ((-not $StateLockOutDone) -and [System.Object]::ReferenceEquals($StateLockDoneTask, $StateLockOutTask)) {
        $StateLockRead = $StateLockOutTask.GetAwaiter().GetResult()
        if ($StateLockRead -le 0) {
          $StateLockOutDone = $true
        } else {
          $StateLockRemaining = $StateLockTestLogCap - $StateLockCaptured
          if ($StateLockRead -gt $StateLockRemaining) {
            $StateLockOverflow = $true
            $StateLockTake = $StateLockRemaining
          } else {
            $StateLockTake = $StateLockRead
          }
          if ($StateLockTake -gt 0) {
            [void]$StateLockOut.Append($StateLockOutBuf, 0, $StateLockTake)
            $StateLockCaptured += $StateLockTake
          }
          $StateLockOutTask = $StateLockProcess.StandardOutput.ReadAsync($StateLockOutBuf, 0, $StateLockOutBuf.Length)
        }
      } elseif ((-not $StateLockErrDone) -and [System.Object]::ReferenceEquals($StateLockDoneTask, $StateLockErrTask)) {
        $StateLockRead = $StateLockErrTask.GetAwaiter().GetResult()
        if ($StateLockRead -le 0) {
          $StateLockErrDone = $true
        } else {
          $StateLockRemaining = $StateLockTestLogCap - $StateLockCaptured
          if ($StateLockRead -gt $StateLockRemaining) {
            $StateLockOverflow = $true
            $StateLockTake = $StateLockRemaining
          } else {
            $StateLockTake = $StateLockRead
          }
          if ($StateLockTake -gt 0) {
            [void]$StateLockErr.Append($StateLockErrBuf, 0, $StateLockTake)
            $StateLockCaptured += $StateLockTake
          }
          $StateLockErrTask = $StateLockProcess.StandardError.ReadAsync($StateLockErrBuf, 0, $StateLockErrBuf.Length)
        }
      }
    }
    if ($StateLockClock.ElapsedMilliseconds -ge $StateLockDeadlineMs) {
      $StateLockTimedOut = $true
      break
    }
  }

  if ($StateLockTimedOut) {
    if (-not (Stop-SurguiStateLockTestProcess $StateLockProcess)) {
      throw 'SURGUI_STATE_LOCK_TEST_FAIL enum=teardown_failed'
    }
    throw 'SURGUI_STATE_LOCK_TEST_FAIL enum=timeout'
  }
  if (-not $StateLockProcess.WaitForExit(5000)) {
    if (-not (Stop-SurguiStateLockTestProcess $StateLockProcess)) {
      throw 'SURGUI_STATE_LOCK_TEST_FAIL enum=teardown_failed'
    }
    throw 'SURGUI_STATE_LOCK_TEST_FAIL enum=timeout'
  }

  if ($StateLockOverflow) {
    throw 'SURGUI_STATE_LOCK_TEST_FAIL enum=output_cap_exceeded'
  }
  $StateLockStdoutText = $StateLockOut.ToString()
  $StateLockStderrText = $StateLockErr.ToString()
  $StateLockCombinedText = $StateLockStdoutText + "`n" + $StateLockStderrText
  $StateLockLines = @($StateLockStdoutText -split '\r?\n')
  if ($StateLockCombinedText -match '(?m)^\s*--- SKIP:') {
    throw 'SURGUI_STATE_LOCK_TEST_FAIL enum=skipped'
  }
  if ($StateLockProcess.ExitCode -ne 0) {
    throw 'SURGUI_STATE_LOCK_TEST_FAIL enum=test_failed'
  }
  $StateLockRunTotal = @($StateLockLines | Where-Object { $_ -cmatch '^=== RUN   ' }).Count
  if ($StateLockRunTotal -ne $StateLockTestNames.Count) {
    throw 'SURGUI_STATE_LOCK_TEST_FAIL enum=run_mismatch'
  }
  $StateLockPassTotal = @($StateLockLines | Where-Object { $_ -cmatch '^--- PASS: ' }).Count
  if ($StateLockPassTotal -ne $StateLockTestNames.Count) {
    throw 'SURGUI_STATE_LOCK_TEST_FAIL enum=pass_mismatch'
  }
  foreach ($name in $StateLockTestNames) {
    $StateLockRunCount = @($StateLockLines | Where-Object { $_ -ceq ('=== RUN   ' + $name) }).Count
    $StateLockPassPattern = '^--- PASS: ' + [regex]::Escape($name) + ' \([0-9]+\.[0-9]+s\)$'
    $StateLockPassCount = @($StateLockLines | Where-Object { $_ -cmatch $StateLockPassPattern }).Count
    if ($StateLockRunCount -ne 1) {
      throw 'SURGUI_STATE_LOCK_TEST_FAIL enum=run_mismatch'
    }
    if ($StateLockPassCount -ne 1) {
      throw 'SURGUI_STATE_LOCK_TEST_FAIL enum=pass_mismatch'
    }
  }
  if (@($StateLockLines | Where-Object { $_ -ceq 'PASS' }).Count -ne 1) {
    throw 'SURGUI_STATE_LOCK_TEST_FAIL enum=summary_missing'
  }
} catch {
  if ($null -ne $StateLockProcess) {
    if (-not (Stop-SurguiStateLockTestProcess $StateLockProcess)) {
      throw 'SURGUI_STATE_LOCK_TEST_FAIL enum=teardown_failed'
    }
  }
  $StateLockMessage = $_.Exception.Message
  if ($StateLockMessage.StartsWith('SURGUI_STATE_LOCK_TEST_FAIL enum=')) {
    throw $StateLockMessage
  }
  throw 'SURGUI_STATE_LOCK_TEST_FAIL enum=runner_error'
}

foreach ($name in $StateLockTestNames) {
  Write-Host "SURGUI_STATE_LOCK_TEST platform=windows mode=in_process_only name=$name run=RUN pass=PASS skip=NONE"
}
Write-Host 'SURGUI_STATE_LOCK_TEST_UNVERIFIED platform=windows scope=in_process_only real_cross_process_ownership=UNVERIFIED actual_tui_restart=UNVERIFIED compile_process_tree_teardown=NOT_INDEPENDENTLY_VERIFIED compile_outer_fallback=actions_job_timeout full_safety_pass=NO reason=process_tree_teardown_unverifiable'

Write-Host 'Verifying scheduler filename resolution test is present...'
$SchedulerFilenameTest = Join-Path $SrcDir 'internal\scheduler\filename_test.go'
if (-not (Test-Path -LiteralPath $SchedulerFilenameTest -PathType Leaf)) {
  throw "Scheduler filename test source missing: $SchedulerFilenameTest. Refusing to build."
}
$SchedulerRunPattern = ''
foreach ($name in $SchedulerTestNames) {
  if (-not (Select-String -LiteralPath $SchedulerFilenameTest -Pattern ('func ' + $name + '\(t \*testing\.T\)') -Quiet)) {
    throw "Scheduler filename test lacks expected test: $name. Refusing to build."
  }
  if ($SchedulerRunPattern -eq '') {
    $SchedulerRunPattern = $name
  } else {
    $SchedulerRunPattern = $SchedulerRunPattern + '|' + $name
  }
}

Write-Host 'Running scheduler filename resolution regression tests (fail closed, clean env, bounded output)...'
$SchedulerTestResult = Invoke-SurguiCleanGoTest -Label 'scheduler-filename' -Package './internal/scheduler' -Pattern "^($SchedulerRunPattern)$"
$SchedulerTestExit = $SchedulerTestResult.ExitCode
$SchedulerTestOutput = @($SchedulerTestResult.Output -split '\r?\n')
foreach ($name in $SchedulerTestNames) {
  if (-not ($SchedulerTestOutput | Select-String -SimpleMatch ('=== RUN   ' + $name) -Quiet)) {
    throw "scheduler filename go test did not run expected test: $name (zero-match guard). Refusing to build."
  }
}
if ($SchedulerTestExit -ne 0) { throw "scheduler filename go test failed with exit code $SchedulerTestExit" }

# ---------------------------------------------------------------------------
# Windows startup diagnostic (test-only, nonfatal evidence).
#
# Opt-in gate: the entire diagnostic below (state setup, test copy, process
# start, marker handling and its output) runs ONLY when the gate is open,
# which requires BOTH SURGUI_CI_STARTUP_DIAGNOSTIC=1 (set explicitly by the
# GitHub workflow build step) AND GITHUB_ACTIONS=true (set by the runner);
# the combination is intended for a GitHub-hosted workflow. When the gate is
# closed the block is skipped cleanly - no state dirs, no file copy, no child
# process,
# no marker line - and the build proceeds exactly as it did before the probe
# existed. The PowerShell 7 guard above is likewise conditional on this gate.
#
# This copies the standalone diagnostic test into the already patched source
# tree, runs it as a separate sequential go test invocation, discards all
# stdout/stderr without buffering or logging, and reads one allowlisted startup
# CI marker plus one allowlisted preflight CI marker from separate small
# bounded marker files. On any failure, timeout, missing marker, or ambiguous
# marker the wrapper prints only CI_DIAG:go_unknown (startup) or
# CI_DIAG:go_preflight_unknown (preflight). No raw test output, paths,
# environment, token, cert, or error text is ever emitted. Requires PowerShell
# 7 for Kill($true).
#
# Comparison evidence only, not a claim of full isolation: the synthetic
# per-run environment is a comparison baseline against production paths, not
# proof that nothing is written outside it. Process-tree cleanup after a
# timeout (Kill($true) plus bounded WaitForExit) is attempted but is NOT
# independently verified here, and runner teardown is the final cleanup
# boundary for anything the probe leaves behind.
#
# The diagnostic is intentionally nonfatal for now (evidence only). Existing
# build/test/packaging failures above and below remain fail-closed.
# ---------------------------------------------------------------------------
if ($DiagnosticEnabled) {
  $DiagnosticMarker = 'CI_DIAG:go_unknown'
  $DiagnosticAllowed = @(
    'CI_DIAG:go_startup_ok',
    'CI_DIAG:go_startup_config',
    'CI_DIAG:go_startup_cert',
    'CI_DIAG:go_startup_lock',
    'CI_DIAG:go_startup_engine',
    'CI_DIAG:go_startup_lifecycle',
    'CI_DIAG:go_startup_bind',
    'CI_DIAG:go_startup_bind_invalid',
    'CI_DIAG:go_startup_bind_addr_in_use',
    'CI_DIAG:go_startup_bind_access_denied',
    'CI_DIAG:go_startup_bind_other',
    'CI_DIAG:go_startup_bind_address_unavailable',
    'CI_DIAG:go_startup_bind_network_down',
    'CI_DIAG:go_startup_bind_address_family_unsupported',
    'CI_DIAG:go_startup_bind_invalid_argument',
    'CI_DIAG:go_startup_bind_socket_limit',
    'CI_DIAG:go_startup_bind_no_buffer_space',
    'CI_DIAG:go_startup_bind_winsock_not_ready',
    'CI_DIAG:go_startup_bind_winsock_version',
    'CI_DIAG:go_startup_bind_winsock_uninitialized',
    'CI_DIAG:go_startup_bind_other_syscall',
    'CI_DIAG:go_startup_bind_addr_error',
    'CI_DIAG:go_startup_bind_dns_error',
    'CI_DIAG:go_startup_bind_other_non_syscall',
    'CI_DIAG:go_startup_serve',
    'CI_DIAG:go_startup_other',
    'CI_DIAG:go_startup_not_ready'
  )
  $PreflightMarker = 'CI_DIAG:go_preflight_unknown'
  $DiagnosticPreflightAllowed = @(
    'CI_DIAG:go_preflight_free',
    'CI_DIAG:go_preflight_address_in_use',
    'CI_DIAG:go_preflight_access_denied',
    'CI_DIAG:go_preflight_address_unavailable',
    'CI_DIAG:go_preflight_network_down',
    'CI_DIAG:go_preflight_address_family_unsupported',
    'CI_DIAG:go_preflight_invalid_argument',
    'CI_DIAG:go_preflight_socket_limit',
    'CI_DIAG:go_preflight_no_buffer_space',
    'CI_DIAG:go_preflight_winsock_not_ready',
    'CI_DIAG:go_preflight_winsock_version',
    'CI_DIAG:go_preflight_winsock_uninitialized',
    'CI_DIAG:go_preflight_other_syscall',
    'CI_DIAG:go_preflight_addr_error',
    'CI_DIAG:go_preflight_dns_error',
    'CI_DIAG:go_preflight_other_non_syscall',
    'CI_DIAG:go_preflight_other'
  )
  # Sanitized bounded numeric OS errno evidence, comparison only. The value is
  # a canonical decimal within the fixed 16-bit range 0..65535; no raw error
  # text, paths, identity, auth, stdout, or stderr is emitted. This numeric
  # category describes the synthetic CI preflight only. Missing, invalid, or
  # failed reads report the fixed unknown.
  $PreflightWinErr = 'CI_DIAG:preflight_winerr_unknown'
  $proc = $null
  try {
    if (-not (Test-Path -LiteralPath $DiagnosticTest -PathType Leaf)) {
      throw 'diagnostic test source missing'
    }
    if (-not $DiagnosticTestDest.StartsWith($RunPrefix, [System.StringComparison]::OrdinalIgnoreCase)) {
      throw 'diagnostic test destination escaped per-run confinement'
    }
    if (Test-Path -LiteralPath $DiagnosticTestDest) {
      throw 'diagnostic test destination already exists'
    }
    if (-not $DiagnosticMarkerFile.StartsWith($RunPrefix, [System.StringComparison]::OrdinalIgnoreCase)) {
      throw 'diagnostic marker escaped per-run confinement'
    }
    if (Test-Path -LiteralPath $DiagnosticMarkerFile) {
      throw 'diagnostic marker already exists'
    }
    if (-not $DiagnosticPreflightFile.StartsWith($RunPrefix, [System.StringComparison]::OrdinalIgnoreCase)) {
      throw 'diagnostic preflight marker escaped per-run confinement'
    }
    if (Test-Path -LiteralPath $DiagnosticPreflightFile) {
      throw 'diagnostic preflight marker already exists'
    }
    if (-not $DiagnosticPreflightErrnoFile.StartsWith($RunPrefix, [System.StringComparison]::OrdinalIgnoreCase)) {
      throw 'diagnostic preflight errno marker escaped per-run confinement'
    }
    if (Test-Path -LiteralPath $DiagnosticPreflightErrnoFile) {
      throw 'diagnostic preflight errno marker already exists'
    }
    Copy-Item -LiteralPath $DiagnosticTest -Destination $DiagnosticTestDest -ErrorAction Stop

    $psi = New-Object System.Diagnostics.ProcessStartInfo
    $psi.FileName = 'go'
    # No quoting is needed inside this argument string: none of these arguments
    # contain spaces, and ProcessStartInfo passes it directly without a shell.
    $psi.Arguments = 'test -p=1 -run=^(TestWindowsStartupDiagnostic|TestSurguiWindowsSocketErrorClassification)$ -count=1 -timeout=45s -v ./cmd/'
    $psi.WorkingDirectory = $SrcDir
    $psi.UseShellExecute = $false
    $psi.RedirectStandardOutput = $true
    $psi.RedirectStandardError = $true
    $psi.CreateNoWindow = $true

    # Start from an empty child environment so CI secrets are not inherited.
    # Only the explicit non-secret allowlist below is copied in.
    $UseEnvironmentDict = ($psi.PSObject.Properties.Name -contains 'Environment')
    if ($UseEnvironmentDict) { $psi.Environment.Clear() } else { $psi.EnvironmentVariables.Clear() }

    foreach ($n in @('PATH', 'SystemRoot', 'SystemDrive', 'windir', 'ComSpec', 'PATHEXT', 'GOROOT')) {
      $v = [System.Environment]::GetEnvironmentVariable($n, [System.EnvironmentVariableTarget]::Process)
      if (-not [string]::IsNullOrEmpty($v)) {
        if ($UseEnvironmentDict) { $psi.Environment[$n] = $v } else { $psi.EnvironmentVariables[$n] = $v }
      }
    }

    # Diagnostic-only confinement via env indirection: all XDG user-dir
    # variables plus the cached XDG_RUNTIME_DIR are set to isolated per-run
    # dirs BEFORE the test process starts, so the cached xdg.RuntimeDir value
    # is confined at startup. The Go test clears XDG_RUNTIME_DIR AFTER process
    # start to exercise fallback to that cached isolated value. Honest
    # limitation: on Windows the fallback may still resolve via the
    # KnownFolder API, which can touch the runner profile outside any
    # isolated tree. This diagnostic therefore does not claim exact
    # reproduction of production paths and cannot guarantee zero writes
    # outside synthetic state; it only confines what env indirection can.
    # This is a comparison baseline only; see the gate note above: cleanup
    # remains unverified until runner teardown. No full isolation is claimed.
    $DiagnosticEnv = @{
      'APPDATA'                                = $DiagAppData
      'LOCALAPPDATA'                           = $DiagLocalAppData
      'USERPROFILE'                            = $DiagUserProfile
      'HOME'                                   = $DiagHome
      'TEMP'                                   = $DiagTemp
      'TMP'                                    = $DiagTemp
      'TMPDIR'                                 = $DiagTemp
      'XDG_CONFIG_HOME'                        = $DiagXdgConfig
      'XDG_STATE_HOME'                         = $DiagXdgState
      'XDG_DATA_HOME'                          = $DiagXdgData
      'XDG_CACHE_HOME'                         = $DiagXdgCache
      'XDG_RUNTIME_DIR'                        = $DiagXdgRuntime
      'XDG_CONFIG_DIRS'                        = $DiagXdgConfigDirs
      'XDG_DATA_DIRS'                          = $DiagXdgDataDirs
      'SURGUI_WINDOWS_DIAGNOSTIC_MARKER_FILE'  = $DiagnosticMarkerFile
      'GOTMPDIR'                               = $GoTmp
      'GOCACHE'                                = $GoCache
      'GOMODCACHE'                             = $GoModCache
      'GOPATH'                                 = $GoPathDir
      'GOFLAGS'                                = '-trimpath'
      'GOTOOLCHAIN'                            = 'local'
      'GOPROXY'                                = 'off'
      'GOSUMDB'                                = 'off'
      'CGO_ENABLED'                            = '0'
      'GOMAXPROCS'                             = '2'
    }
    foreach ($k in $DiagnosticEnv.Keys) {
      $v = [string]$DiagnosticEnv[$k]
      if ($UseEnvironmentDict) { $psi.Environment[$k] = $v } else { $psi.EnvironmentVariables[$k] = $v }
    }
    # Diagnostic-only SystemRoot restore: TestMain replaces SystemRoot with a
    # temporary directory, and this test needs the correct Windows system root
    # for comparison. Populate the isolated child env from the actual
    # parent-process value via the .NET process env getter. The value is never
    # logged. If empty, the key stays unset and the Go test returns without a
    # marker, so the wrapper reports the fixed unknown literals below.
    $DiagnosticSystemRootValue = [System.Environment]::GetEnvironmentVariable('SystemRoot', [System.EnvironmentVariableTarget]::Process)
    if (-not [string]::IsNullOrEmpty($DiagnosticSystemRootValue)) {
      if ($UseEnvironmentDict) { $psi.Environment['SURGUI_DIAGNOSTIC_SYSTEM_ROOT'] = $DiagnosticSystemRootValue } else { $psi.EnvironmentVariables['SURGUI_DIAGNOSTIC_SYSTEM_ROOT'] = $DiagnosticSystemRootValue }
    }

    $proc = [System.Diagnostics.Process]::Start($psi)
    # Discard output without buffering: never retain or log raw bytes.
    $nullStream = [System.IO.Stream]::Null
    $stdoutDiscard = $proc.StandardOutput.BaseStream.CopyToAsync($nullStream)
    $stderrDiscard = $proc.StandardError.BaseStream.CopyToAsync($nullStream)
    $Exited = $proc.WaitForExit(60000)
    if (-not $Exited) {
      # Timeout: terminate the entire process tree (PowerShell 7). The Go test
      # binary spawns a child; Kill() without the tree flag would orphan it.
      # WaitForExit is bounded and its result is required; a failure to
      # terminate fails the build and never silently continues. This cleanup
      # path is not independently verified; runner teardown is the final
      # cleanup boundary.
      $Terminated = $false
      try {
        try {
          $proc.Kill($true)
        } catch {
          if (-not $proc.HasExited) { throw }
        }
        $Terminated = $proc.WaitForExit(5000)
      } catch {
        $Terminated = $false
      }
      if (-not $Terminated) {
        throw 'Failed to terminate diagnostic test process tree after timeout. Refusing to build.'
      }
    } else {
      # Bounded drain of the discard pumps; no output retained.
      try { $stdoutDiscard.Wait(5000) | Out-Null } catch { }
      try { $stderrDiscard.Wait(5000) | Out-Null } catch { }
    }

    # Small bounded preflight marker read: independent of the main marker
    # because it is written before engine startup. Accept one exact
    # allowlisted literal only; emit the canonical literal, never raw text.
    $FoundPreflightMarkers = @()
    if (Test-Path -LiteralPath $DiagnosticPreflightFile) {
      $preflightInfo = Get-Item -LiteralPath $DiagnosticPreflightFile
      if ($preflightInfo.Length -gt 0 -and $preflightInfo.Length -lt 256) {
        $preflightCandidate = ([System.IO.File]::ReadAllText($preflightInfo.FullName)).Trim()
        foreach ($allowedPreflightMarker in $DiagnosticPreflightAllowed) {
          if ([string]::Equals($allowedPreflightMarker, $preflightCandidate, [System.StringComparison]::Ordinal)) {
            $FoundPreflightMarkers += $allowedPreflightMarker
            break
          }
        }
      }
    }
    if ($FoundPreflightMarkers.Count -eq 1) {
      $PreflightMarker = $FoundPreflightMarkers[0]
    } else {
      $PreflightMarker = 'CI_DIAG:go_preflight_unknown'
    }

    # Small bounded numeric errno read, comparison only. Accept the separate
    # "<existing preflight marker>.errno" file ONLY on successful process
    # completion, and ONLY 1..5 ASCII digit bytes matching the fixed canonical
    # form. Re-derive the decimal output from the parsed invariant uint; never
    # echo candidate or arbitrary bytes. Fixed 16-bit bound: 0..65535.
    if ($Exited -and $proc.ExitCode -eq 0) {
      if (Test-Path -LiteralPath $DiagnosticPreflightErrnoFile -PathType Leaf) {
        $errnoInfo = Get-Item -LiteralPath $DiagnosticPreflightErrnoFile
        if ($errnoInfo.Length -ge 1 -and $errnoInfo.Length -le 5) {
          $errnoBytes = [System.IO.File]::ReadAllBytes($errnoInfo.FullName)
          $errnoDigitsOnly = $true
          foreach ($errnoByte in $errnoBytes) {
            if ($errnoByte -lt 0x30 -or $errnoByte -gt 0x39) {
              $errnoDigitsOnly = $false
              break
            }
          }
          if ($errnoDigitsOnly) {
            $errnoText = [System.Text.Encoding]::ASCII.GetString($errnoBytes)
            if ($errnoText -match '^(0|[1-9][0-9]{0,4})$') {
              $errnoValue = [uint32]0
              if ([uint32]::TryParse($errnoText, [System.Globalization.NumberStyles]::None, [System.Globalization.CultureInfo]::InvariantCulture, [ref]$errnoValue)) {
                if ($errnoValue -le 65535) {
                  $PreflightWinErr = 'CI_DIAG:preflight_winerr_' + $errnoValue.ToString([System.Globalization.CultureInfo]::InvariantCulture)
                }
              }
            }
          }
        }
      }
    }

    $FoundMarkers = @()
    if ($Exited -and $proc.ExitCode -eq 0) {
      # Small bounded marker read: accept one exact allowlisted literal only.
      if (Test-Path -LiteralPath $DiagnosticMarkerFile) {
        $markerInfo = Get-Item -LiteralPath $DiagnosticMarkerFile
        if ($markerInfo.Length -gt 0 -and $markerInfo.Length -lt 256) {
          $candidate = ([System.IO.File]::ReadAllText($markerInfo.FullName)).Trim()
          # Ordinal, case-sensitive comparison against the allowlist. The
          # emitted value is always the canonical allowlist literal, never
          # the untrusted candidate text and never a raw error.
          foreach ($allowedMarker in $DiagnosticAllowed) {
            if ([string]::Equals($allowedMarker, $candidate, [System.StringComparison]::Ordinal)) {
              $FoundMarkers += $allowedMarker
              break
            }
          }
        }
      }
    }
    if ($FoundMarkers.Count -eq 1) {
      $DiagnosticMarker = $FoundMarkers[0]
    } else {
      $DiagnosticMarker = 'CI_DIAG:go_unknown'
    }
  } catch {
    $TerminateFailure = 'Failed to terminate diagnostic test process tree after timeout. Refusing to build.'
    # Never mask a termination failure as unknown evidence; fail the build.
    # Never emit marker paths or raw errors here.
    if ($_.Exception.Message -eq $TerminateFailure) {
      throw
    }
    if ($null -ne $proc) {
      try {
        if (-not $proc.HasExited) {
          try {
            $proc.Kill($true)
          } catch {
            if (-not $proc.HasExited) { throw $TerminateFailure }
          }
          if (-not $proc.WaitForExit(5000)) {
            throw $TerminateFailure
          }
        }
      } catch {
        # Cleanup failure must fail the build, never silently continue as unknown.
        throw $TerminateFailure
      }
    }
    $DiagnosticMarker = 'CI_DIAG:go_unknown'
    $PreflightWinErr = 'CI_DIAG:preflight_winerr_unknown'
  }
  Write-Host $DiagnosticMarker
  Write-Host $PreflightMarker
  Write-Host $PreflightWinErr
}

Write-Host 'Compiling Surge for windows/amd64 (reproducible flags)...'
Push-Location $SrcDir
try {
  $env:CGO_ENABLED = '0'
  $env:GOTOOLCHAIN = 'local'
  $env:GOMAXPROCS = '2'
  $env:GOMEMLIMIT = '2GiB'
  $env:GOFLAGS = '-trimpath'
  $env:GOOS = 'windows'
  $env:GOARCH = 'amd64'
  $env:TMPDIR = $SandboxTmp
  $env:TMP = $SandboxTmp
  $env:TEMP = $SandboxTmp
  $env:GOTMPDIR = $GoTmp
  $env:GOCACHE = $GoCache
  $env:GOMODCACHE = $GoModCache
  $env:GOPATH = $GoPathDir
  & go build -trimpath -ldflags="-s -w" -o $Out .
  if ($LASTEXITCODE -ne 0) { throw "go build failed with exit code $LASTEXITCODE" }
} finally {
  Pop-Location
}

Write-Host 'Checking Tauri resource destination...'
if (-not (Test-Path $Out)) { throw "Expected resource not found: $Out" }
if (-not (Test-Path $CommittedLicense)) { throw "Expected resource not found: $CommittedLicense" }
Get-Item $Out, $CommittedLicense | Format-Table Name, Length, FullName | Out-String | Write-Host

Write-Host 'OK: staged Tauri resource: src-tauri/resources/surge-x86_64-pc-windows-msvc.exe'
