<script lang="ts">
  import QueueScreen from "./QueueScreen.svelte";
  import CollisionDialog from "./CollisionDialog.svelte";
  import { SAMPLE_ITEMS } from "./sampleData";
  import type { BulkAction, QueueItem, RecordRetireTarget } from "./queue/types";
  import type { SelectedRemovalTarget } from "./queue/selected-removal";
  import { NativeQueueController } from "./queue/native-controller";
  import { projectBatchRecovery } from "./queue/native-controller";
  import type { BatchRecoveryView, CollisionAction, NativeState } from "./queue/native-controller";
  import { focusAfterAdmissionDismiss } from "./queue/admission-focus";
  import {
    BATCH_STATUS_LABELS,
    MAX_BATCH_LINES,
    MAX_CONCURRENT_DOWNLOADS_DEFAULT,
    MAX_CONCURRENT_DOWNLOADS_MAX,
    MAX_CONCURRENT_DOWNLOADS_MIN,
    consumeRecoveryDraft,
    downloadDirErrorMessage,
    formatRateBpsToMb,
    isFolderPickerResultStale,
    isValidMaxConcurrentValue,
    mergeRecoverableLines,
    normalizePickedFolder,
    parseRateMbToBps,
    rateInputErrorMessage,
    resolveBatchDraft,
    resolveFolderPickerResult,
    validateDownloadDirValue,
  } from "./queue/queue";
  import {
    focusRestoreStep,
    restoreUnconfirmedToDraft,
  } from "./queue/unconfirmed-restore";
  import {
    buildUnconfirmedRestoreEntries,
    orderedRecoveryLines,
    type UnconfirmedRestoreEntry,
  } from "./queue/unconfirmed-restore";
  import { draftAfterConnectionLoss, resolveAppTab, type AppTab } from "./queue/view-tabs";
  import { onDestroy, onMount } from "svelte";
  import { tick, untrack } from "svelte";
  import { invoke } from "@tauri-apps/api/core";
  import { listen } from "@tauri-apps/api/event";
  import logoUrl from "../assets/surge-logo.webp";

  // Tauri runtime starts offline/empty and never pretends to be connected.
  // The browser build (no Tauri globals) shows clearly labeled SAMPLE DATA
  // and never touches invoke.
  const isTauri: boolean =
    typeof window !== "undefined" &&
    ("__TAURI__" in window || "__TAURI_INTERNALS__" in window);

  const sampleItems: QueueItem[] = SAMPLE_ITEMS;

  // Native (Tauri-only) connection state. The bearer token lives only in the
  // password input and is cleared immediately on submit; it is passed straight
  // to the controller (which forwards it to Rust invoke) and never stored.
  let endpoint = $state("");
  let token = $state("");
  let addUrl = $state("");
  // View tabs: Downloads is the default; Settings holds speed, concurrency,
  // folder and advanced connection. Drafts live outside the tab conditional so
  // switching tabs never clears edits and never restarts the daemon.
  let activeTab = $state<AppTab>("downloads");
  let snapshot = $state<NativeState>({ phase: "offline", connectionSeq: 0, items: [], error: null, refreshing: false, controllingId: null, adding: false, addOutcome: null, collision: null, batch: null, admissionNotices: [], managed: false, rateLimitBps: null, rateLoading: false, rateSaving: false, rateError: null, rateUnconfirmed: false, maxConcurrent: null, maxConcurrentLoading: false, maxConcurrentSaving: false, maxConcurrentError: null, maxConcurrentUnconfirmed: false, maxConcurrentRestartPending: false, downloadDir: null, downloadDirLoading: false, downloadDirSaving: false, downloadDirError: null, downloadDirUnconfirmed: false, locationOpeningId: null, locationError: null, locationErrorId: null, bulkAction: null, bulkSummary: null, bulkUncertainties: [], bulkUncertaintyOverflow: 0, hashIntentWarnings: [], hashIntentWarningOverflow: 0, hashDefaultEnabled: null, hashDefaultLoading: false, hashDefaultSaving: false, hashDefaultError: null, hashes: [], hashesLoading: false, hashError: null });
  // Per-batch hash choice. Initialized from the persisted default; the user
  // may override per batch without changing the default. Snapshotted once at
  // submission so an in-flight toggle cannot retarget the running batch.
  let hashForBatch = $state(false);
  let hashBatchDirty = $state(false);
  // Incremented only by an explicit user toggle. Lets a completed batch tell
  // whether its own reset would overwrite a newer choice made after submit.
  let hashChoiceRevision = 0;
  let rateDraft = $state("");
  let rateDirty = $state(false);
  let rateTouched = $state(false);
  let maxConcurrentDraft = $state("");
  let maxConcurrentDirty = $state(false);
  let maxConcurrentTouched = $state(false);
  let downloadDirDraft = $state("");
  let downloadDirDirty = $state(false);
  let downloadDirTouched = $state(false);
  let downloadDirPicking = $state(false);
  let downloadDirPickerError = $state<string | null>(null);
  // Bumps on every user keystroke in the folder input so a pick that settles
  // after newer typing is recognised as stale even if the text reverted.
  let downloadDirRevision = $state(0);
  let addOperationSeq = 0;
  let rateSaveSeq = 0;
  let maxConcurrentSaveSeq = 0;
  let downloadDirSaveSeq = 0;
  let recoveredBatches = $state<BatchRecoveryView[]>([]);
  let pendingRecoveryLines = $state<string[]>([]);
  // Never included in rendered state or automatic recovery. Session only.
  let unconfirmedLines: string[] = [];
  let unconfirmedRestoreEntries: UnconfirmedRestoreEntry[] = [];
  let unconfirmedCount = $state(0);
  let confirmUnconfirmedRestore = $state(false);
  let revealedAdmissionLinks = $state<Record<string, string | null>>({});
  let knownAdmissionHandles: string[] = [];
  let addUrlInput = $state<HTMLTextAreaElement | null>(null);
  let addPanelFallback = $state<HTMLElement | null>(null);
  let restoreTriggerButton = $state<HTMLButtonElement | null>(null);
  let cancelRestoreButton = $state<HTMLButtonElement | null>(null);
  const maxConcurrentOptions = Array.from(
    { length: MAX_CONCURRENT_DOWNLOADS_MAX - MAX_CONCURRENT_DOWNLOADS_MIN + 1 },
    (_, index) => MAX_CONCURRENT_DOWNLOADS_MIN + index,
  );

  let controller: NativeQueueController | null = null;
  if (isTauri) {
    controller = new NativeQueueController(
      (command, args) => invoke(command, args ?? {}) as Promise<unknown>,
      (s) => {
        snapshot = s;
      },
      5000,
      (event, handler) => listen(event, handler),
    );
  }

  // Managed auto-start: exactly once on native mount, never in browser
  // sample mode. Preserves the optional manual endpoint/token form below.
  let managedAutoStarted = $state(false);

  onMount(() => {
    if (!isTauri || !controller) return;
    if (managedAutoStarted) return;
    managedAutoStarted = true;
    const starting = controller.startManaged();
    // captureAbandonedBatch runs synchronously before the first await, so a
    // detached batch is recoverable and editable while still connecting.
    pullRecoveries(controller);
    restoreRecoveredDraft();
    void starting.then(() => {
      pullRecoveries(controller);
      restoreRecoveredDraft();
    });
  });

  onDestroy(() => {
    controller?.dispose();
    controller = null;
  });

  const queueMode = $derived(snapshot.phase === "connected" ? "native" : "offline");
  const isConnecting = $derived(snapshot.phase === "connecting");
  const isConnected = $derived(snapshot.phase === "connected");
  const isAdding = $derived(snapshot.adding === true);
  const isManaged = $derived(snapshot.managed === true);
  const batch = $derived(snapshot.batch ?? null);
  const collisionPrompt = $derived(snapshot.collision ?? null);
  const admissionNotices = $derived(snapshot.admissionNotices ?? []);
  const batchRunning = $derived(batch?.running === true);
  // Disable the whole add surface for the entire batch, not just the gaps
  // between individual add requests.
  const addBusy = $derived(isAdding || batchRunning);
  // Keep the add surface available while offline/connecting so a recovered
  // draft can be reviewed and edited; submission still requires a connection.
  const showAddPanel = $derived(
    isConnected ||
      addUrl.trim().length > 0 ||
      pendingRecoveryLines.length > 0 ||
      unconfirmedCount > 0 ||
      admissionNotices.length > 0 ||
      recoveredBatches.length > 0,
  );
  const batchHasAmbiguous = $derived(
    batch?.results.some((result) => result.status === "ambiguous") === true,
  );
  const recoveredUncertainCount = $derived(
    recoveredBatches.reduce((total, recovery) => total + recovery.uncertainCount, 0),
  );
  const recoveredUnsentCount = $derived(
    recoveredBatches.reduce((total, recovery) => total + recovery.unsentCount, 0),
  );
  const recoveredRejectedCount = $derived(
    recoveredBatches.reduce((total, recovery) => total + recovery.rejectedCount, 0),
  );
  const recoveredAcceptedCount = $derived(
    recoveredBatches.reduce((total, recovery) => total + recovery.acceptedCount, 0),
  );
  const rateLimitBps = $derived(snapshot.rateLimitBps ?? null);
  const rateLoading = $derived(snapshot.rateLoading === true);
  const rateSaving = $derived(snapshot.rateSaving === true);
  const rateError = $derived(snapshot.rateError ?? null);
  const rateUnconfirmed = $derived(snapshot.rateUnconfirmed === true);
  const locationOpeningId = $derived(snapshot.locationOpeningId ?? null);
  const locationError = $derived(snapshot.locationError ?? null);
  const locationErrorId = $derived(snapshot.locationErrorId ?? null);
  const bulkAction = $derived(snapshot.bulkAction ?? null);
  const bulkSummary = $derived(snapshot.bulkSummary ?? null);
  const bulkUncertainties = $derived(snapshot.bulkUncertainties ?? []);
  const bulkUncertaintyOverflow = $derived(snapshot.bulkUncertaintyOverflow ?? 0);
  const hashIntentWarnings = $derived(snapshot.hashIntentWarnings ?? []);
  const hashIntentWarningOverflow = $derived(snapshot.hashIntentWarningOverflow ?? 0);
  const hashDefaultEnabled = $derived(snapshot.hashDefaultEnabled ?? null);
  const hashDefaultLoading = $derived(snapshot.hashDefaultLoading === true);
  const hashDefaultSaving = $derived(snapshot.hashDefaultSaving === true);
  const hashDefaultError = $derived(snapshot.hashDefaultError ?? null);
  const hashDefaultUnconfirmed = $derived(snapshot.hashDefaultUnconfirmed === true);
  const hashes = $derived(snapshot.hashes ?? []);
  const hashesLoading = $derived(snapshot.hashesLoading === true);
  const hashError = $derived(snapshot.hashError ?? null);
  // A batch hash choice is resolved only by a loaded persisted default or an
  // explicit per-batch toggle. Until then, submitting would silently guess
  // "disabled" even when the saved default is true. A default save in flight
  // leaves the old value visible, so that old value is not a confirmed basis
  // for an implicit batch until the save settles.
  const hashDefaultBaselineStable = $derived(
    !hashDefaultSaving &&
      !hashDefaultLoading &&
      hashDefaultEnabled !== null &&
      hashForBatch === hashDefaultEnabled,
  );
  const hashChoiceResolved = $derived(hashBatchDirty || hashDefaultBaselineStable);
  const hashChoiceUnknown = $derived(isManaged && !hashChoiceResolved);
  const canSubmitBatch = $derived(
    isConnected &&
      !addBusy &&
      addUrl.trim().length > 0 &&
      !hashChoiceUnknown,
  );
  // Explicit retry for the invalidated-baseline state: another controller's
  // definite save clears this controller's cached default without setting an
  // error. The automatic load runs once per epoch, so without this the value
  // stays null with help text mentioning retry but no button. Read-only;
  // never shown for poison, saving, loading, error, or offline.
  const showHashNullRetry = $derived(
    isConnected &&
      isManaged &&
      hashDefaultEnabled === null &&
      !hashDefaultLoading &&
      !hashDefaultSaving &&
      !hashDefaultError &&
      !hashDefaultUnconfirmed,
  );

  // Load the managed limit once per connection epoch. The draft lives in the
  // UI so list polls never overwrite an in-progress edit. The baseline load
  // runs even while a dirty draft survives a reconnect; the mirror effect
  // below refuses to replace that edit. tryClaim gates the auto attempt so a
  // failed read never loops; manual Retry calls loadRate() directly and
  // reconnect (epoch bump) allows exactly one new auto attempt.
  $effect(() => {
    const phase = snapshot.phase;
    const managed = snapshot.managed === true;
    const known = snapshot.rateLimitBps;
    const loading = snapshot.rateLoading === true;
    const poisoned = snapshot.rateUnconfirmed === true;
    untrack(() => {
      if (!isTauri || !controller) return;
      if (phase !== "connected" || !managed) return;
      if (known !== null || loading || poisoned) return;
      if (!controller.tryClaimRateAutoLoad()) return;
      void controller.loadRate();
    });
  });

  // Mirror the confirmed value into the draft only while the user has no
  // unsaved edit, so background loads never clobber typing.
  $effect(() => {
    const known = snapshot.rateLimitBps;
    untrack(() => {
      if (rateDirty) return;
      if (known === null || known === undefined) return;
      rateDraft = formatRateBpsToMb(known);
      rateTouched = false;
    });
  });

  // A clean rate draft is cleared when the connection leaves managed/connected
  // so a stale value never looks like the new daemon's limit. A dirty draft is
  // preserved across reconnect and is never applied without an explicit save.
  $effect(() => {
    const phase = snapshot.phase;
    const managed = snapshot.managed === true;
    untrack(() => {
      if (phase !== "connected" || !managed) {
        const next = draftAfterConnectionLoss(rateDraft, rateDirty, rateTouched);
        rateDraft = next.draft;
        rateDirty = next.dirty;
        rateTouched = next.touched;
      }
    });
  });

  // Load the daemon concurrency setting once per connection epoch. This is
  // the saved settings value, not the running daemon's active concurrency.
  // The read is authoritative state, not a draft mutation, so it runs even
  // while a dirty draft survives a reconnect: gating it on maxConcurrentDirty
  // left maxConcurrent null and the select/Save disabled. The mirror effect
  // below still refuses to overwrite an edit, so nothing reaches the daemon
  // without an explicit save.
  $effect(() => {
    const phase = snapshot.phase;
    const known = snapshot.maxConcurrent;
    const loading = snapshot.maxConcurrentLoading === true;
    const poisoned = snapshot.maxConcurrentUnconfirmed === true;
    untrack(() => {
      if (!isTauri || !controller) return;
      if (phase !== "connected") return;
      if (known !== null || loading || poisoned) return;
      if (!controller.tryClaimMaxConcurrentAutoLoad()) return;
      void controller.loadMaxConcurrent();
    });
  });

  // Mirror the saved value into the select only while the user has no unsaved
  // edit, so background loads never clobber a choice.
  $effect(() => {
    const known = snapshot.maxConcurrent;
    untrack(() => {
      if (maxConcurrentDirty) return;
      if (known === null || known === undefined) return;
      maxConcurrentDraft = String(known);
      maxConcurrentTouched = false;
    });
  });

  // A clean concurrency draft is cleared when the connection leaves connected
  // so a stale value never looks like the new daemon's setting. A dirty draft
  // survives reconnect and is only applied by an explicit save.
  $effect(() => {
    const phase = snapshot.phase;
    untrack(() => {
      if (phase !== "connected") {
        const next = draftAfterConnectionLoss(
          maxConcurrentDraft,
          maxConcurrentDirty,
          maxConcurrentTouched,
        );
        maxConcurrentDraft = next.draft;
        maxConcurrentDirty = next.dirty;
        maxConcurrentTouched = next.touched;
      }
    });
  });

  // Load the saved default download folder once per connection epoch. The
  // read runs even with a dirty draft surviving reconnect; the mirror below
  // never overwrites an edit, so nothing reaches the daemon without save.
  $effect(() => {
    const phase = snapshot.phase;
    const known = snapshot.downloadDir;
    const loading = snapshot.downloadDirLoading === true;
    const poisoned = snapshot.downloadDirUnconfirmed === true;
    const concurrentPoisoned = snapshot.maxConcurrentUnconfirmed === true;
    untrack(() => {
      if (!isTauri || !controller) return;
      if (phase !== "connected") return;
      if (known !== null || loading || poisoned || concurrentPoisoned) return;
      if (!controller.tryClaimDownloadDirAutoLoad()) return;
      void controller.loadDownloadDir();
    });
  });

  // Mirror the saved folder into the input only while the user has no unsaved
  // edit, so background loads never clobber typing.
  $effect(() => {
    const known = snapshot.downloadDir;
    untrack(() => {
      if (downloadDirDirty) return;
      if (known === null || known === undefined) return;
      downloadDirDraft = known;
      downloadDirTouched = false;
    });
  });

  // A clean folder draft is cleared when the connection leaves connected so a
  // stale path never looks like the new daemon's folder. A dirty draft
  // survives reconnect and is only applied by an explicit save.
  $effect(() => {
    const phase = snapshot.phase;
    untrack(() => {
      if (phase !== "connected") {
        const next = draftAfterConnectionLoss(
          downloadDirDraft,
          downloadDirDirty,
          downloadDirTouched,
        );
        downloadDirDraft = next.draft;
        downloadDirDirty = next.dirty;
        downloadDirTouched = next.touched;
      }
    });
  });

  // Detached batch lines wait outside the controller until no batch is running.
  // Merging appends after any newer draft, so recovery can never overwrite text
  // the user typed while reconnecting. It does not wait for a connection: the
  // editable draft is available offline and only submission needs the daemon.
  $effect(() => {
    const busy = addBusy;
    const queued = pendingRecoveryLines.length;
    untrack(() => {
      if (busy || queued === 0) return;
      addUrl = mergeRecoverableLines(addUrl, pendingRecoveryLines);
      pendingRecoveryLines = [];
    });
  });

  $effect(() => {
    const handles = admissionNotices.map((notice) => notice.handle);
    untrack(() => {
      const hasNewNotice = handles.some((handle) => !knownAdmissionHandles.includes(handle));
      if (hasNewNotice) {
        if (Object.keys(revealedAdmissionLinks).length > 0) revealedAdmissionLinks = {};
      } else {
        const next = { ...revealedAdmissionLinks };
        let changed = false;
        for (const handle of Object.keys(next)) {
          if (!handles.includes(handle)) {
            delete next[handle];
            changed = true;
          }
        }
        if (changed) revealedAdmissionLinks = next;
      }
      knownAdmissionHandles = handles;
    });
  });

  // Load the persisted hash default once per connection epoch. Reconciles
  // after reconnect/startup so a stale default never persists.
  $effect(() => {
    const phase = snapshot.phase;
    untrack(() => {
      if (!isTauri || !controller) return;
      if (phase !== "connected") return;
      if (!controller.tryClaimHashDefaultAutoLoad()) return;
      void controller.loadHashDefault();
    });
  });

  // The per-batch checkbox starts from the persisted default. A user override
  // is kept until the batch is submitted; an in-flight batch is never
  // retargeted by a late default load.
  $effect(() => {
    const def = snapshot.hashDefaultEnabled;
    const running = batchRunning;
    untrack(() => {
      if (hashBatchDirty) return;
      if (running) return;
      if (def === null || def === undefined) return;
      hashForBatch = def;
    });
  });

  // Load visible hashes once per managed connection; manual connections stay
  // empty so another daemon's digests can never read as the current state.
  // The controller claim is one-shot per epoch: snapshot cloning changes the
  // rows identity on every emit, so an empty or failed load must not re-trigger
  // from this effect. Manual hash refresh is the explicit retry, and the
  // controller owns bounded pending-row polling plus completion triggers.
  $effect(() => {
    const phase = snapshot.phase;
    const managed = snapshot.managed === true;
    untrack(() => {
      if (!isTauri || !controller) return;
      if (phase !== "connected" || !managed) return;
      if (!controller.tryClaimHashesAutoLoad()) return;
      void controller.loadHashes();
    });
  });

  // Clear per-batch override when leaving connected so a stale choice never
  // looks like the new daemon's default. The persisted default itself stays
  // cached and is reloaded on the next connection.
  $effect(() => {
    const phase = snapshot.phase;
    untrack(() => {
      if (phase !== "connected") {
        hashBatchDirty = false;
      }
    });
  });

  const rateParsed = $derived(parseRateMbToBps(rateDraft));
  const rateLocalError = $derived(
    rateDirty && !rateParsed.ok ? rateInputErrorMessage(rateParsed.reason) : null,
  );
  const rateInvalid = $derived(!!(rateLocalError || rateError));
  const rateErrorVisible = $derived(!rateLoading && !!(rateLocalError || rateError));
  const rateDescribedBy = $derived(rateErrorVisible ? "global-rate-help global-rate-error" : "global-rate-help");
  const rateCanSave = $derived(
    isManaged &&
      isConnected &&
      !rateLoading &&
      !rateSaving &&
      !rateUnconfirmed &&
      rateDirty &&
      rateParsed.ok,
  );
  const rateInputDisabled = $derived(!isManaged || !isConnected || rateLoading || rateSaving || rateUnconfirmed);
  const rateCurrentLabel = $derived(
    rateLimitBps === null || rateLimitBps === undefined
      ? null
      : rateLimitBps === 0
        ? "Current: Unlimited (0)"
        : `Current: ${formatRateBpsToMb(rateLimitBps)} MB/s`,
  );

  const maxConcurrent = $derived(snapshot.maxConcurrent ?? null);
  const maxConcurrentLoading = $derived(snapshot.maxConcurrentLoading === true);
  const maxConcurrentSaving = $derived(snapshot.maxConcurrentSaving === true);
  const maxConcurrentError = $derived(snapshot.maxConcurrentError ?? null);
  const maxConcurrentUnconfirmed = $derived(snapshot.maxConcurrentUnconfirmed === true);
  const maxConcurrentRestartPending = $derived(snapshot.maxConcurrentRestartPending === true);
  const maxConcurrentParsed = $derived(
    maxConcurrentDraft === "" ? null : Number(maxConcurrentDraft),
  );
  const maxConcurrentLocalError = $derived(
    maxConcurrentTouched &&
      maxConcurrentDraft !== "" &&
      !isValidMaxConcurrentValue(maxConcurrentParsed)
      ? "Choose a whole number from 1 to 10."
      : null,
  );
  const maxConcurrentInvalid = $derived(!!(maxConcurrentLocalError || maxConcurrentError));
  const maxConcurrentErrorVisible = $derived(
    !maxConcurrentLoading && !!(maxConcurrentLocalError || maxConcurrentError),
  );
  const maxConcurrentDescribedBy = $derived(
    maxConcurrentErrorVisible
      ? "max-concurrent-help max-concurrent-error"
      : "max-concurrent-help",
  );
  const maxConcurrentCanSave = $derived(
    isManaged &&
      isConnected &&
      !maxConcurrentLoading &&
      !maxConcurrentSaving &&
      !maxConcurrentUnconfirmed &&
      maxConcurrent !== null &&
      isValidMaxConcurrentValue(maxConcurrentParsed) &&
      maxConcurrentParsed !== maxConcurrent,
  );
  const maxConcurrentInputDisabled = $derived(
    !isManaged ||
      !isConnected ||
      maxConcurrentLoading ||
      maxConcurrentSaving ||
      maxConcurrentUnconfirmed ||
      maxConcurrent === null,
  );
  const maxConcurrentSavedLabel = $derived(
    maxConcurrent === null
      ? null
      : `Saved daemon value: ${maxConcurrent}. Surge applies it only after a daemon restart; the app does not restart it.`,
  );

  const downloadDir = $derived(snapshot.downloadDir ?? null);
  const downloadDirLoading = $derived(snapshot.downloadDirLoading === true);
  const downloadDirSaving = $derived(snapshot.downloadDirSaving === true);
  const downloadDirError = $derived(snapshot.downloadDirError ?? null);
  const downloadDirUnconfirmed = $derived(snapshot.downloadDirUnconfirmed === true);
  const downloadDirSettingsBlocked = $derived(
    downloadDirUnconfirmed || maxConcurrentUnconfirmed,
  );
  const downloadDirValidation = $derived(validateDownloadDirValue(downloadDirDraft));
  const downloadDirLocalError = $derived(
    downloadDirTouched && !downloadDirValidation.ok
      ? downloadDirErrorMessage(downloadDirValidation.reason)
      : null,
  );
  const downloadDirInvalid = $derived(!!(downloadDirLocalError || downloadDirError));
  const downloadDirErrorVisible = $derived(
    !downloadDirLoading && !!(downloadDirLocalError || downloadDirError),
  );
  const downloadDirDescribedBy = $derived(
    downloadDirErrorVisible
      ? "download-dir-help download-dir-error"
      : "download-dir-help",
  );
  const downloadDirCanSave = $derived(
    isManaged &&
      isConnected &&
      !downloadDirLoading &&
      !downloadDirSaving &&
      !downloadDirSettingsBlocked &&
      downloadDir !== null &&
      downloadDirValidation.ok &&
      downloadDirDraft !== downloadDir,
  );
  const downloadDirInputDisabled = $derived(
    !isManaged ||
      !isConnected ||
      downloadDirLoading ||
      downloadDirSaving ||
      downloadDirSettingsBlocked ||
      downloadDir === null,
  );
  const downloadDirSavedLabel = $derived(
    downloadDir === null
      ? null
      : downloadDir === ""
        ? "Saved: daemon current directory. New downloads use it; queued downloads are unchanged."
        : `Saved: ${downloadDir}. New downloads use it; queued downloads are unchanged.`,
  );
  // Native folder picker: managed bundled-daemon connections only. A manual
  // (possibly remote) daemon's filesystem is not this machine's, so the
  // picker is disabled there and the typed daemon-side path remains the only
  // route. Cancellation leaves the draft untouched; a pick only fills the
  // draft and still requires an explicit Save (no auto-write, no shell).
  const downloadDirPickerDisabled = $derived(
    !isManaged ||
      !isConnected ||
      downloadDirLoading ||
      downloadDirSaving ||
      downloadDirSettingsBlocked ||
      downloadDir === null ||
      downloadDirPicking,
  );
  const downloadDirPickerVisibleError = $derived(
    !downloadDirLoading && downloadDirPickerError !== null,
  );

  async function handleDownloadDirBrowse() {
    if (!isTauri || !controller || downloadDirPickerDisabled) return;
    const activeController = controller;
    // Capture the connection epoch and the exact draft/revision before the
    // native dialog opens. Anything typed, reconnected or swapped while the
    // dialog is open makes the late result stale and it must be dropped.
    const captured = {
      epoch: activeController.connectionEpoch(),
      draft: downloadDirDraft,
      revision: downloadDirRevision,
    };
    downloadDirPicking = true;
    downloadDirPickerError = null;
    try {
      const dialog = await import("@tauri-apps/plugin-dialog").catch(() => null);
      if (!dialog || typeof dialog.open !== "function") {
        if (
          !isFolderPickerResultStale(captured, {
            epoch: activeController.connectionEpoch(),
            draft: downloadDirDraft,
            revision: downloadDirRevision,
            connected: snapshot.phase === "connected",
            sameController: controller === activeController,
          })
        ) {
          downloadDirPickerError =
            "Folder picker is unavailable in this build. Type or paste the daemon-side path.";
        }
        return;
      }
      // Native dialog only; never spawns a shell. `directory: true` keeps the
      // picker to folders; cancellation resolves to null and is swallowed.
      const picked = await dialog.open({
        directory: true,
        multiple: false,
        title: "Choose default download folder",
      });
      const settlement = resolveFolderPickerResult(
        captured,
        {
          epoch: activeController.connectionEpoch(),
          draft: downloadDirDraft,
          revision: downloadDirRevision,
          connected: snapshot.phase === "connected",
          sameController: controller === activeController,
        },
        normalizePickedFolder(picked),
      );
      // Stale picks, stale cancellations and stale validation failures never
      // touch the draft and never write an error. A fresh pick only fills
      // the draft and still requires an explicit Save (no auto-write).
      if (settlement.kind === "ignore") return;
      if (settlement.kind === "invalid") {
        downloadDirPickerError = downloadDirErrorMessage(settlement.reason);
        return;
      }
      downloadDirDraft = settlement.value;
      downloadDirDirty = true;
      downloadDirTouched = true;
      downloadDirRevision += 1;
      downloadDirPickerError = null;
    } catch {
      if (
        isFolderPickerResultStale(captured, {
          epoch: activeController.connectionEpoch(),
          draft: downloadDirDraft,
          revision: downloadDirRevision,
          connected: snapshot.phase === "connected",
          sameController: controller === activeController,
        })
      ) {
        return;
      }
      downloadDirPickerError = "Folder picker could not be opened. Try again.";
    } finally {
      downloadDirPicking = false;
    }
  }

  async function handleDownloadDirSave(event: SubmitEvent) {
    event.preventDefault();
    if (!isTauri || !controller) return;
    if (!isManaged || !isConnected || downloadDirSaving || downloadDirLoading || downloadDirSettingsBlocked) return;
    downloadDirTouched = true;
    const checked = validateDownloadDirValue(downloadDirDraft);
    if (!checked.ok || downloadDir === null) return;
    const activeController = controller;
    const epoch = activeController.connectionEpoch();
    const requestId = ++downloadDirSaveSeq;
    const before = downloadDir;
    const value = checked.value;
    const submittedDraft = downloadDirDraft;
    // Keep the draft dirty until the daemon confirms on the same epoch. If the
    // connection drops, the submitted draft and its uncertain outcome stay
    // visible; nothing is auto-retried on reconnect.
    const ok = await activeController.setDownloadDir(before, value);
    // Only the connection/request that started this save may touch the draft.
    if (controller !== activeController) return;
    if (requestId !== downloadDirSaveSeq) return;
    if (epoch !== activeController.connectionEpoch()) return;
    // A newer edit wins over a late confirmation; never clear or overwrite it.
    if (downloadDirDraft !== submittedDraft) return;
    if (ok) {
      untrack(() => {
        downloadDirDraft = value;
        downloadDirDirty = false;
        downloadDirTouched = false;
        downloadDirRevision += 1;
      });
    } else {
      untrack(() => {
        downloadDirDirty = true;
      });
    }
  }

  async function handleMaxConcurrentSave(event: SubmitEvent) {
    event.preventDefault();
    if (!isTauri || !controller) return;
    if (!isManaged || !isConnected || maxConcurrentSaving || maxConcurrentLoading || maxConcurrentUnconfirmed) return;
    maxConcurrentTouched = true;
    if (maxConcurrent === null || !isValidMaxConcurrentValue(maxConcurrentParsed)) return;
    const activeController = controller;
    const epoch = activeController.connectionEpoch();
    const requestId = ++maxConcurrentSaveSeq;
    const before = maxConcurrent;
    const value = maxConcurrentParsed;
    const submittedDraft = maxConcurrentDraft;
    // Keep the draft dirty until the daemon confirms on the same epoch. If the
    // connection drops, the submitted draft and its uncertain outcome stay
    // visible; nothing is auto-retried on reconnect.
    const ok = await activeController.setMaxConcurrent(before, value);
    // Only the connection/request that started this save may touch the draft.
    if (controller !== activeController) return;
    if (requestId !== maxConcurrentSaveSeq) return;
    if (epoch !== activeController.connectionEpoch()) return;
    // A newer edit wins over a late confirmation; never clear or overwrite it.
    if (maxConcurrentDraft !== submittedDraft) return;
    if (ok) {
      untrack(() => {
        maxConcurrentDraft = String(value);
        maxConcurrentDirty = false;
        maxConcurrentTouched = false;
      });
    } else {
      untrack(() => {
        maxConcurrentDirty = true;
      });
    }
  }

  async function handleRateSave(event: SubmitEvent) {
    event.preventDefault();
    if (!isTauri || !controller) return;
    if (!isManaged || !isConnected || rateSaving || rateLoading || rateUnconfirmed) return;
    rateTouched = true;
    const parsed = parseRateMbToBps(rateDraft);
    if (!parsed.ok) return;
    const activeController = controller;
    const epoch = activeController.connectionEpoch();
    const requestId = ++rateSaveSeq;
    const submittedDraft = rateDraft;
    // Keep the draft dirty until the daemon confirms on the same epoch. If the
    // connection drops, the submitted draft and its uncertain outcome stay
    // visible; nothing is auto-retried on reconnect.
    const ok = await activeController.setRateLimit(parsed.bytes);
    // Only the connection/request that started this save may touch the draft.
    if (controller !== activeController) return;
    if (requestId !== rateSaveSeq) return;
    if (epoch !== activeController.connectionEpoch()) return;
    // A newer edit wins over a late confirmation; never clear or overwrite it.
    if (rateDraft !== submittedDraft) return;
    if (ok) {
      untrack(() => {
        rateDraft = formatRateBpsToMb(parsed.bytes);
        rateDirty = false;
        rateTouched = false;
      });
    } else {
      untrack(() => {
        rateDirty = true;
      });
    }
  }

  function handleOpenLocation(id: string) {
    if (!isTauri) return;
    void controller?.openLocation(id);
  }

  function handleClearLocationError() {
    controller?.clearLocationError();
  }

  // One honest connection label for the branded header — no daemon is ever
  // implied beyond the four real phases. Never colour-only: the dot always
  // travels with its state word.
  const connLabel = $derived(
    snapshot.phase === "connected"
      ? snapshot.refreshing
        ? "Refreshing…"
        : "Connected"
      : snapshot.phase === "connecting"
        ? "Connecting…"
        : snapshot.phase === "error"
          ? "Connection failed"
          : "Offline",
  );
  const connTone = $derived(
    snapshot.phase === "connected"
      ? "is-live"
      : snapshot.phase === "connecting"
        ? "is-busy"
        : snapshot.phase === "error"
          ? "is-error"
          : "",
  );

  // Merge only recoveries not yet delivered to the input. Consumed lines are
  // cleared so connect/disconnect cannot wipe the current draft or resurrect a
  // link the user removed, submitted or already recovered.
  function restoreRecoveredDraft(): void {
    const restored = consumeRecoveryDraft(addUrl, pendingRecoveryLines);
    addUrl = restored.draft;
    pendingRecoveryLines = restored.pending;
  }

  function dismissRecoveredBatch(id: number): void {
    // Notices are display-only projections; dismissing removes the notice and
    // there is no raw recovery left to restore it silently later.
    recoveredBatches = recoveredBatches.filter((recovery) => recovery.id !== id);
  }

  function pullRecoveries(activeController: NativeQueueController | null): void {
    if (!activeController) return;
    const drained = activeController.drainBatchRecoveries();
    if (drained.length === 0) return;
    const notices: BatchRecoveryView[] = [];
    const lines: string[] = [];
    for (const recovery of drained) {
      const entries = buildUnconfirmedRestoreEntries(
        orderedRecoveryLines(recovery.results, {
          ambiguous: recovery.uncertain,
          unsent: recovery.unsent,
          rejected: recovery.rejected,
        }),
      );
      const projected = projectBatchRecovery(recovery);
      notices.push(projected.view);
      lines.push(...projected.lines);
      unconfirmedLines.push(...projected.unconfirmed);
      unconfirmedRestoreEntries.push(...entries);
      // Drop the raw signed arrays now that only redacted results and the
      // editable-draft lines remain.
      recovery.results.length = 0;
      recovery.uncertain.length = 0;
      recovery.unsent.length = 0;
      recovery.rejected.length = 0;
    }
    recoveredBatches = [...recoveredBatches, ...notices];
    unconfirmedCount = unconfirmedLines.length;
    pendingRecoveryLines = [...pendingRecoveryLines, ...lines];
    if (!addBusy) restoreRecoveredDraft();
  }

  async function handleConnect(event: SubmitEvent) {
    event.preventDefault();
    if (!controller || isConnecting) return;
    restoreRecoveredDraft();
    const nextEndpoint = endpoint.trim();
    const nextToken = token;
    token = "";
    const connecting = controller.connect(nextEndpoint, nextToken);
    // The controller captures the abandoned batch synchronously before its
    // first await; drain it now so recovery shows while still connecting.
    pullRecoveries(controller);
    restoreRecoveredDraft();
    await connecting;
    pullRecoveries(controller);
    restoreRecoveredDraft();
  }

  function handleRefresh() {
    void controller?.refresh();
  }

  function handleDisconnect() {
    const activeController = controller;
    const rateNext = draftAfterConnectionLoss(rateDraft, rateDirty, rateTouched);
    rateDraft = rateNext.draft;
    rateDirty = rateNext.dirty;
    rateTouched = rateNext.touched;
    const maxNext = draftAfterConnectionLoss(
      maxConcurrentDraft,
      maxConcurrentDirty,
      maxConcurrentTouched,
    );
    maxConcurrentDraft = maxNext.draft;
    maxConcurrentDirty = maxNext.dirty;
    maxConcurrentTouched = maxNext.touched;
    const dirNext = draftAfterConnectionLoss(
      downloadDirDraft,
      downloadDirDirty,
      downloadDirTouched,
    );
    downloadDirDraft = dirNext.draft;
    downloadDirDirty = dirNext.dirty;
    downloadDirTouched = dirNext.touched;
    downloadDirPickerError = null;
    hashBatchDirty = false;
    void activeController?.disconnect();
    pullRecoveries(activeController);
    restoreRecoveredDraft();
  }

  async function handleManagedRetry() {
    if (!controller || isConnecting) return;
    const activeController = controller;
    const starting = activeController.startManaged();
    pullRecoveries(activeController);
    restoreRecoveredDraft();
    await starting;
    pullRecoveries(activeController);
    restoreRecoveredDraft();
  }

  function handleRateRetry() {
    if (!controller) return;
    if (!isManaged || !isConnected || rateLoading || rateSaving || rateUnconfirmed) return;
    void controller.loadRate();
  }

  function handleMaxConcurrentRetry() {
    if (!controller) return;
    if (!isConnected || maxConcurrentLoading || maxConcurrentSaving || maxConcurrentUnconfirmed) return;
    // Reloading discards the unsaved draft so the fresh daemon value can be
    // mirrored into the select (e.g. after a 409 conflict).
    maxConcurrentDirty = false;
    maxConcurrentTouched = false;
    void controller.loadMaxConcurrent();
  }

  function handleDownloadDirRetry() {
    if (!controller) return;
    if (!isConnected || downloadDirLoading || downloadDirSaving || downloadDirSettingsBlocked) return;
    // Reloading discards the unsaved draft so the fresh daemon value can be
    // mirrored into the input (e.g. after a 409 conflict). Bumping the
    // revision invalidates any picker still open from before the discard.
    downloadDirDirty = false;
    downloadDirTouched = false;
    downloadDirRevision += 1;
    downloadDirPickerError = null;
    void controller.loadDownloadDir();
  }

  function handleHashRetry() {
    if (!controller) return;
    if (!isConnected) return;
    void controller.loadHashDefault();
  }

  function handleHashesRefresh() {
    if (!controller) return;
    if (!isConnected || !isManaged) return;
    void controller.refreshHashes();
  }

  async function handleHashDefaultToggle(enabled: boolean, input: HTMLInputElement) {
    if (!isTauri || !controller) return;
    if (!isConnected || hashDefaultSaving || hashDefaultLoading || hashDefaultUnconfirmed) return;
    const activeController = controller;
    const epoch = activeController.connectionEpoch();
    const ok = await activeController.setHashDefault(enabled);
    if (controller !== activeController) return;
    if (epoch !== activeController.connectionEpoch()) return;
    const confirmed = activeController.state.hashDefaultEnabled === true;
    if (!input.isConnected) return;
    if (!ok) {
      // The DOM may still show the attempted value because the confirmed state
      // did not change. Restore it explicitly for enable and disable failures.
      input.checked = confirmed;
      return;
    }
    input.checked = confirmed;
    void activeController.loadHashes();
  }

  const showManagedRetry = $derived(
    snapshot.phase === "error" || (snapshot.phase === "offline" && managedAutoStarted),
  );
  const managedRetryLabel = $derived(snapshot.phase === "error" ? "Retry bundled daemon" : "Start bundled daemon");

  function selectTab(tab: AppTab) {
    activeTab = resolveAppTab(tab);
  }

  function handleTabKeydown(event: KeyboardEvent) {
    const target = event.currentTarget as HTMLElement | null;
    const tabs = target?.parentElement?.querySelectorAll('[role="tab"]');
    let next: AppTab | null = null;
    if (event.key === "ArrowRight") next = activeTab === "downloads" ? "settings" : "downloads";
    else if (event.key === "ArrowLeft") next = activeTab === "settings" ? "downloads" : "settings";
    else if (event.key === "Home") next = "downloads";
    else if (event.key === "End") next = "settings";
    if (next) {
      event.preventDefault();
      selectTab(next);
      // Move focus to the newly selected tab for screenreader/keyboard users.
      queueMicrotask(() => {
        const list = tabs ?? document.querySelectorAll('[role="tab"]');
        for (const el of Array.from(list ?? [])) {
          if ((el as HTMLElement).dataset.tab === next) {
            (el as HTMLElement).focus();
            break;
          }
        }
      });
    }
  }

  function handleNativeControl(action: "pause" | "resume", id: string) {
    // Native-only: always route through the controller bridge. Never mutate
    // rows locally; ack does not mean the daemon transitioned (it settles async).
    if (!isTauri) return;
    void controller?.control(action, id);
  }

  function handleNativeRetire(target: RecordRetireTarget) {
    // Native-only: relay the exact captured ID+incarnation+connection key.
    // Never retarget from a fresher row or fetch a new token.
    if (!isTauri || typeof target.connectionKey !== "number") return;
    void controller?.retireRecord(target.id, target.incarnation, target.connectionKey);
  }

  function handleNativeRetireSelected(targets: ReadonlyArray<SelectedRemovalTarget>) {
    // Native connected only: relay the exact frozen targets handed off by the
    // selected-removal confirmation. The controller rechecks the current
    // epoch and snapshot; no list refresh or automatic retry is triggered.
    if (!isTauri || !isConnected || !controller) return;
    void controller.retireSelected(targets);
  }

  function handleDismissSelectedRetire() {
    // Explicit dismissal only; the controller keeps unresolved outcomes until then.
    if (!isTauri || !controller) return;
    controller.dismissSelectedRetire();
  }

  function handleBulkControl(action: BulkAction) {
    // Applies to the daemon's whole queue, not the rows currently shown.
    if (!isTauri) return;
    void controller?.bulkControl(action);
  }

  function handleDismissBulkUncertainty(id: number) {
    if (!isTauri) return;
    controller?.dismissBulkUncertainty(id);
  }

  function handleDismissBulkUncertaintyOverflow() {
    if (!isTauri) return;
    controller?.dismissBulkUncertaintyOverflow();
  }

  function handleDismissHashIntentWarning(id: number) {
    if (!isTauri) return;
    controller?.dismissHashIntentWarning(id);
  }

  function handleDismissHashIntentWarningOverflow() {
    if (!isTauri) return;
    controller?.dismissHashIntentWarningOverflow();
  }

  function isAdmissionLinkShown(handle: string): boolean {
    return (
      Object.prototype.hasOwnProperty.call(revealedAdmissionLinks, handle) &&
      revealedAdmissionLinks[handle] !== null
    );
  }

  function isAdmissionLinkUnavailable(handle: string): boolean {
    return (
      Object.prototype.hasOwnProperty.call(revealedAdmissionLinks, handle) &&
      revealedAdmissionLinks[handle] === null
    );
  }

  function clearRevealedAdmissionLink(handle: string): void {
    if (!Object.prototype.hasOwnProperty.call(revealedAdmissionLinks, handle)) return;
    const next = { ...revealedAdmissionLinks };
    delete next[handle];
    revealedAdmissionLinks = next;
  }

  function handleToggleAdmissionLink(handle: string): void {
    if (!controller) return;
    if (isAdmissionLinkShown(handle)) {
      clearRevealedAdmissionLink(handle);
      return;
    }
    const link = controller.revealAdmissionLink(handle);
    const next = { ...revealedAdmissionLinks };
    next[handle] = typeof link === "string" && link.length > 0 ? link : null;
    revealedAdmissionLinks = next;
  }

  function handleCheckAdmission(handle: string) {
    if (!isTauri || !controller) return;
    void controller.checkAdmissionStatus(handle);
  }

  async function handleDismissAdmission(handle: string): Promise<void> {
    if (!isTauri || !controller) return;
    clearRevealedAdmissionLink(handle);
    const handles = admissionNotices.map((notice) => notice.handle);
    const dismissed = await controller.dismissAdmission(handle);
    if (!dismissed) return;
    await tick();
    const buttons =
      typeof document === "undefined"
        ? []
        : Array.from(
            document.querySelectorAll<HTMLButtonElement>(
              "[data-admission-action][data-admission-handle]",
            ),
          );
    const controls = buttons
      .filter((button) => button.dataset.admissionHandle !== undefined)
      .map((button) => ({
        handle: button.dataset.admissionHandle ?? "",
        disabled: button.disabled,
        focus: () => button.focus(),
      }));
    focusAfterAdmissionDismiss(handle, {
      handles,
      controls,
      addInput: addUrlInput,
      addPanelFallback,
    });
  }

  function handleCollisionChoose(action: CollisionAction) {
    if (!isTauri) return;
    controller?.resolveCollision(action);
  }

  function handleCollisionDismiss() {
    if (!isTauri) return;
    controller?.dismissCollision();
  }

  function handleCollisionUnsupported(message: string) {
    if (!isTauri) return;
    controller?.failCollision(message);
  }

  async function handleAdd(event: SubmitEvent) {
    event.preventDefault();
    if (!isTauri || !controller) return;
    // The persisted hash default must be loaded, or the per-batch choice must
    // be an explicit user override. Never submit "hashing disabled" by guess.
    if (!canSubmitBatch) return;
    const input = addUrl.trim();
    if (!input) return;
    const activeController = controller;
    const operationId = ++addOperationSeq;
    const epoch = activeController.connectionEpoch();
    // Snapshot the per-batch hash choice once; the running batch keeps this
    // value even if the checkbox or default changes mid-batch.
    const hashSnapshot = hashForBatch;
    const hashChoiceRevisionAtSubmit = hashChoiceRevision;
    addUrl = "";
    const result = await activeController.addBatch(input, hashSnapshot);
    const restoreEntries = buildUnconfirmedRestoreEntries(
      orderedRecoveryLines(result.results, {
        ambiguous: result.unconfirmed,
        recoverable: result.recoverable,
      }),
    );
    unconfirmedLines.push(...result.unconfirmed);
    unconfirmedRestoreEntries.push(...restoreEntries);
    unconfirmedCount = unconfirmedLines.length;
    // A reconnect, a newer submission or a disposed controller makes this
    // result stale; the resolver returns null and leaves the input untouched.
    // Accepted, pending and duplicate links are complete. Recoverable lines
    // remain so the user can fix or resend deliberately; never auto-retry.
    const nextDraft = resolveBatchDraft({
      draft: addUrl,
      submitted: input,
      hasResults: result.results.length > 0,
      recoverable: result.recoverable,
      operationId,
      currentOperationId: addOperationSeq,
      epoch,
      currentEpoch: activeController.connectionEpoch(),
      sameController: controller === activeController,
    });
    if (nextDraft !== null) addUrl = nextDraft;
    // A stale batch is no longer allowed to touch the input through the epoch
    // resolver, but its full original lines are preserved separately. Restore
    // them only through the non-overwriting merge effect above.
    pullRecoveries(activeController);
    // Only the submission that still owns this connection epoch may reset the
    // next batch's choice. A reconnect, a newer submission, or a newer user
    // toggle must keep whatever choice belongs to the current epoch.
    const ownsAdd =
      controller === activeController &&
      operationId === addOperationSeq &&
      epoch === activeController.connectionEpoch();
    if (ownsAdd && hashChoiceRevision === hashChoiceRevisionAtSubmit) {
      // The next batch starts again from the persisted default.
      untrack(() => {
        hashBatchDirty = false;
        const def = snapshot.hashDefaultEnabled;
        if (def !== null && def !== undefined) hashForBatch = def;
      });
    }
    // A newly queued batch may carry hash intents; reconcile visible rows.
    if (isManaged) void activeController.refreshHashes();
  }

  async function beginUnconfirmedRestore(): Promise<void> {
    if (addBusy || unconfirmedLines.length === 0) return;
    confirmUnconfirmedRestore = true;
    await tick();
    focusRestoreStep("open", {
      trigger: restoreTriggerButton,
      cancel: cancelRestoreButton,
      editor: addUrlInput,
    });
  }

  function cancelUnconfirmedRestore(): void {
    confirmUnconfirmedRestore = false;
    void tick().then(() => {
      focusRestoreStep("cancel", {
        trigger: restoreTriggerButton,
        cancel: cancelRestoreButton,
        editor: addUrlInput,
      });
    });
  }

  async function restoreUnconfirmed(): Promise<void> {
    const outcome = restoreUnconfirmedToDraft({
      draft: addUrl,
      unconfirmed: unconfirmedLines,
      entries: unconfirmedRestoreEntries,
      confirmed: confirmUnconfirmedRestore,
      busy: addBusy,
    });
    if (!outcome.applied) return;
    // This only edits the draft. It never submits or invokes the controller.
    addUrl = outcome.draft;
    unconfirmedLines = outcome.remaining;
    unconfirmedRestoreEntries = [];
    unconfirmedCount = 0;
    confirmUnconfirmedRestore = false;
    await tick();
    focusRestoreStep("confirmed", {
      trigger: restoreTriggerButton,
      cancel: cancelRestoreButton,
      editor: addUrlInput,
    });
  }
</script>

<main class="app">
  {#if !isTauri}
    <QueueScreen items={sampleItems} mode="sample" />
  {:else}
    <header class="topbar">
      <span class="starfield" aria-hidden="true"></span>
      <div class="brand">
        <img class="brand-logo" src={logoUrl} alt="" width="1376" height="768" decoding="async" />
        <span class="brand-divider" aria-hidden="true"></span>
        <span class="brand-text">
          <h1 class="wordmark">Surgui</h1>
          <span class="section-name">{activeTab === "settings" ? "Settings" : "Downloads"}</span>
        </span>
      </div>
      <div class="tabs" role="tablist" aria-label="Primary" tabindex="-1" onkeydown={handleTabKeydown}>
        <button
          type="button"
          role="tab"
          data-tab="downloads"
          aria-selected={activeTab === "downloads" ? "true" : "false"}
          aria-controls="panel-downloads"
          id="tab-downloads"
          tabindex={activeTab === "downloads" ? 0 : -1}
          class="tab"
          data-active={activeTab === "downloads" ? "true" : undefined}
          onclick={() => selectTab("downloads")}
        >
          Downloads
        </button>
        <button
          type="button"
          role="tab"
          data-tab="settings"
          aria-selected={activeTab === "settings" ? "true" : "false"}
          aria-controls="panel-settings"
          id="tab-settings"
          tabindex={activeTab === "settings" ? 0 : -1}
          class="tab"
          data-active={activeTab === "settings" ? "true" : undefined}
          onclick={() => selectTab("settings")}
        >
          <svg class="tab-gear" viewBox="0 0 16 16" width="14" height="14" aria-hidden="true" focusable="false">
            <g fill="none" stroke="currentColor" stroke-width="1.4" stroke-linejoin="round">
              <path d="M14.06 6.71 L14.06 9.29 L11.7 9.53 L13.2 11.38 L11.38 13.2 L9.53 11.7 L9.29 14.06 L6.71 14.06 L6.47 11.7 L4.62 13.2 L2.8 11.38 L4.3 9.53 L1.94 9.29 L1.94 6.71 L4.3 6.47 L2.8 4.62 L4.62 2.8 L6.47 4.3 L6.71 1.94 L9.29 1.94 L9.53 4.3 L11.38 2.8 L13.2 4.62 L11.7 6.47 Z" />
              <circle cx="8" cy="8" r="2.2" />
            </g>
          </svg>
          Settings
        </button>
      </div>
      <span class="conn-badge {connTone}" role="status" aria-label={`Connection: ${connLabel}`}>
        <span class="conn-badge-dot" aria-hidden="true"></span>{connLabel}
      </span>
    </header>
    <section class="conn-panel" aria-label="Daemon connection">
      {#if snapshot.error}
        <p class="conn-error" id="daemon-error" role="alert">{snapshot.error}</p>
      {/if}
      <div class="conn-actions">
        {#if showManagedRetry}
          <button
            type="button"
            class="btn"
            onclick={handleManagedRetry}
            disabled={isConnecting}
          >
            {managedRetryLabel}
          </button>
        {/if}
        <button
          type="button"
          class="btn"
          onclick={handleRefresh}
          disabled={!isConnected || snapshot.refreshing}
        >
          {snapshot.refreshing && isConnected ? "Refreshing…" : "Refresh"}
        </button>
        <button
          type="button"
          class="btn"
          onclick={handleDisconnect}
          disabled={snapshot.phase === "offline"}
        >
          Disconnect
        </button>
      </div>
    </section>
    {#if recoveredBatches.length > 0}
      <section class="add-panel" aria-label="Interrupted batch recovery">
        <p class="add-feedback" role="status">
          Recovered from an interrupted batch. In-flight outcome unknown for {recoveredUncertainCount} link{recoveredUncertainCount === 1 ? "" : "s"}. The unsent tail of {recoveredUnsentCount} link{recoveredUnsentCount === 1 ? "" : "s"} was not attempted. Definitely accepted or tracked before the interruption: {recoveredAcceptedCount}.{recoveredRejectedCount > 0 ? ` Definitively rejected: ${recoveredRejectedCount}.` : ""}
        </p>
        {#each recoveredBatches as recovery (recovery.id)}
          <ol class="batch-results recovery-results" aria-label={`Recovered batch ${recovery.id} link outcomes`}>
            {#each recovery.results as result}
              <li class="batch-row is-{result.status}">
                <span class="batch-status">{BATCH_STATUS_LABELS[result.status]}</span>
                <span class="batch-url">{result.line}</span>
                <span class="batch-note">{result.message}</span>
              </li>
            {/each}
          </ol>
          <div class="add-actions">
            <button
              type="button"
              class="btn"
              onclick={() => dismissRecoveredBatch(recovery.id)}
              aria-label={`Dismiss recovered batch ${recovery.id} notice`}
            >
              Dismiss notice
            </button>
          </div>
        {/each}
        <p class="add-feedback">Unconfirmed means the daemon may have accepted it; those links are kept separately. Not attempted means it was never sent; Invalid or Failed means it was rejected. Nothing was retried automatically.</p>
      </section>
    {/if}
    <div id="panel-downloads" role="tabpanel" aria-labelledby="tab-downloads" tabindex="0" hidden={activeTab !== "downloads"}>
    {#if showAddPanel}
      <section class="add-panel" aria-label="Add downloads" tabindex="-1" bind:this={addPanelFallback}>
        {#if unconfirmedCount > 0}
          <div class="batch-summary" aria-label="Unconfirmed links">
            <p class="add-feedback" role="status">{unconfirmedCount} unconfirmed link{unconfirmedCount === 1 ? "" : "s"} kept separately from the editor.</p>
            {#if confirmUnconfirmedRestore}
              <p class="add-feedback" role="alert">These may already have been added; restoring can lead to duplicates. Restoring only places the links in the editor; it does not submit them.</p>
              <div class="add-actions">
                <button type="button" class="btn" disabled={addBusy} onclick={restoreUnconfirmed}>Confirm restore</button>
                <button type="button" class="btn" bind:this={cancelRestoreButton} onclick={cancelUnconfirmedRestore}>Cancel</button>
              </div>
            {:else}
              <button type="button" class="btn" bind:this={restoreTriggerButton} disabled={addBusy} onclick={beginUnconfirmedRestore}>Restore unconfirmed links</button>
            {/if}
          </div>
        {/if}
        {#if admissionNotices.length > 0}
          <div class="admission-notices" role="group" aria-label="Unconfirmed admission status">
            <p class="add-feedback">Initial add attempts could not be confirmed. A matching status record may belong to an earlier attempt; it does not prove this request was admitted, is running, or that its file is safe. Checking status never retries, adds, or deletes. Reveal link can show the original request, if available. Do not resend based on status alone. Unconfirmed links remain separate until you explicitly restore them.</p>
            <ul class="admission-list">
              {#each admissionNotices as notice (notice.handle)}
                <li
                  class="admission-row"
                  data-admission-handle={notice.handle}
                  aria-busy={notice.checking || notice.dismissing ? "true" : undefined}
                >
                  <p class="admission-meta">Attempt {notice.attempt}</p>
                  <p
                    class="admission-link-warning"
                    id={`admission-link-warning-${notice.handle}`}
                  >Warning: revealing shows the full original link for this attempt as plain text. Links can contain secrets and can be visible to anyone viewing this screen.</p>
                  {#if !notice.available}
                    <p class="admission-status" role="status">Status unavailable after the connection changed. Check status is disabled; Dismiss clears only this local warning.</p>
                  {:else if notice.checking}
                    <p class="admission-status" role="status">Checking historical status…</p>
                  {:else if notice.check === "intent"}
                    <p class="admission-status" role="status">Historical advisory: a matching intent record may belong to an earlier attempt. It cannot prove this attempt was admitted; the add result is unclear. Check status does not retry, add, or delete anything.</p>
                  {:else if notice.check === "committed"}
                    <p class="admission-status" role="status">Historical advisory: a matching committed record may belong to an earlier attempt. It cannot prove this attempt was admitted, is running, or that the file is safe. Check status does not retry, add, or delete anything.</p>
                  {:else if notice.check === "inconclusive"}
                    <p class="admission-status" role="status">Inconclusive: status cannot be determined. Checking status did not retry, add, or delete anything.</p>
                  {:else}
                    <p class="admission-status" role="note">Outcome unclear. Reveal link can show the original request, if available. Status alone does not confirm it was admitted. Check status does not retry, add, or delete anything.</p>
                  {/if}
                  {#if notice.error}
                    <p class="conn-error" role="alert">{notice.error}</p>
                  {/if}
                  {#if isAdmissionLinkShown(notice.handle)}
                    <div class="admission-link-reveal" id={`admission-link-${notice.handle}`}>
                      <p class="admission-link-value">{revealedAdmissionLinks[notice.handle]}</p>
                    </div>
                  {:else if isAdmissionLinkUnavailable(notice.handle)}
                    <p class="admission-status" id={`admission-link-${notice.handle}`} role="status">Original link unavailable. It cannot be recovered or guessed from the saved list, batch position, or status checks.</p>
                  {/if}
                  <div class="add-actions">
                    <button
                      type="button"
                      class="btn"
                      data-admission-action="check"
                      data-admission-handle={notice.handle}
                      onclick={() => handleCheckAdmission(notice.handle)}
                      disabled={!notice.available || notice.checking || notice.dismissing}
                      aria-busy={notice.checking ? "true" : undefined}
                      aria-label={`Check status for admission warning ${notice.attempt}`}
                    >
                      {notice.checking ? "Checking…" : "Check status"}
                    </button>
                    <button
                      type="button"
                      class="btn"
                      data-admission-action="dismiss"
                      data-admission-handle={notice.handle}
                      onclick={() => handleDismissAdmission(notice.handle)}
                      disabled={notice.dismissing || notice.checking}
                      aria-busy={notice.dismissing ? "true" : undefined}
                      aria-label={`Dismiss admission warning ${notice.attempt}`}
                    >
                      {notice.dismissing ? "Dismissing…" : "Dismiss"}
                    </button>
                    <button
                      type="button"
                      class="btn"
                      data-admission-action="reveal"
                      data-admission-handle={notice.handle}
                      onclick={() => handleToggleAdmissionLink(notice.handle)}
                      disabled={notice.dismissing}
                      aria-expanded={isAdmissionLinkShown(notice.handle) ? "true" : "false"}
                      aria-controls={isAdmissionLinkShown(notice.handle) || isAdmissionLinkUnavailable(notice.handle) ? `admission-link-${notice.handle}` : undefined}
                      aria-describedby={`admission-link-warning-${notice.handle}`}
                      aria-label={isAdmissionLinkShown(notice.handle) ? `Hide link for admission warning ${notice.attempt}` : `Reveal link for admission warning ${notice.attempt}`}
                    >
                      {isAdmissionLinkShown(notice.handle) ? "Hide link" : "Reveal link"}
                    </button>
                  </div>
                </li>
              {/each}
            </ul>
          </div>
        {/if}
        <form class="add-form" onsubmit={handleAdd}>
          <div class="field add-field">
            <label class="field-label" for="add-url">Download URLs</label>
            <textarea
              id="add-url"
              class="field-input url-lines"
              rows="8"
              required
              autocomplete="off"
              spellcheck="false"
              placeholder="https://example.com/file.iso"
              bind:this={addUrlInput}
              bind:value={addUrl}
              disabled={addBusy}
            ></textarea>
          </div>
          <div class="field hash-field">
            <div class="hash-controls">
              <label class="hash-check" for="hash-batch">
                <input
                  id="hash-batch"
                  type="checkbox"
                  class="hash-input"
                  bind:checked={hashForBatch}
                  onchange={() => { hashBatchDirty = true; hashChoiceRevision += 1; }}
                  disabled={!isManaged || !isConnected || addBusy}
                  aria-describedby="hash-batch-help"
                />
                <span class="hash-check-text">Compute hashes for this batch</span>
              </label>
              <label class="hash-check hash-persist" for="hash-save-default">
                <input
                  id="hash-save-default"
                  type="checkbox"
                  class="hash-input"
                  checked={hashDefaultEnabled === true}
                  onchange={(event) => {
                    const input = event.currentTarget;
                    void handleHashDefaultToggle(input.checked, input);
                  }}
                  disabled={!isManaged || !isConnected || hashDefaultSaving || hashDefaultLoading || hashDefaultUnconfirmed || addBusy}
                  aria-describedby="hash-batch-help"
                  aria-busy={hashDefaultSaving ? "true" : undefined}
                />
                <span class="hash-check-text">Enable hashing by default</span>
              </label>
            </div>
            {#if !isManaged}
              <p class="field-help" id="hash-batch-help">Available only on the bundled daemon connection.</p>
            {:else if hashDefaultEnabled !== null}
              <p class="field-help" id="hash-batch-help">Default for future batches: {hashDefaultEnabled ? "on" : "off"}.</p>
            {/if}
            {#if hashDefaultLoading}
              <p class="add-feedback" role="status">Loading hashing default…</p>
            {:else if hashDefaultError}
              <p class="conn-error" role="alert">{hashDefaultError}</p>
              {#if !hashDefaultUnconfirmed}
                <div class="add-actions">
                  <button type="button" class="btn" onclick={handleHashRetry}>
                    Retry loading default
                  </button>
                </div>
              {/if}
            {:else if hashDefaultSaving}
              <p class="add-feedback" role="status">Saving default…</p>
            {/if}
            {#if showHashNullRetry}
              <div class="add-actions">
                <button type="button" class="btn" onclick={handleHashRetry}>
                  Retry loading default
                </button>
              </div>
            {/if}
            {#if hashChoiceUnknown && !hashDefaultLoading}
              {#if hashDefaultSaving}
                <p class="field-help" id="hash-choice-help" role="note">
                  Saving the hashing default. This batch will use it only after the save settles. Choose compute hashes for this batch explicitly to submit now; the old default is not used by guess.
                </p>
              {:else if hashDefaultUnconfirmed}
                <p class="field-help" id="hash-choice-help" role="note">
                  The saved hashing default is unknown. Choose compute hashes for this batch explicitly before adding; changing the saved default is disabled until the app restarts. No default is guessed.
                </p>
              {:else}
                <p class="field-help" id="hash-choice-help" role="note">
                  The saved hashing default is not loaded. Choose compute hashes for this batch explicitly, or retry loading the default before adding. No default is guessed.
                </p>
              {/if}
            {/if}
          </div>
          <div class="add-actions">
            <button
              type="submit"
              class="btn"
              disabled={addBusy || addUrl.trim().length === 0 || !isConnected || hashChoiceUnknown}
              aria-busy={addBusy ? "true" : undefined}
              aria-describedby={hashChoiceUnknown && !hashDefaultLoading ? "hash-choice-help" : undefined}
            >
              {!isConnected ? "Connect to add" : batchRunning ? "Adding links…" : isAdding ? "Adding…" : "Add downloads"}
            </button>
          </div>
        </form>
        {#if !isConnected}
          <p class="add-feedback" role="note">Offline or connecting — this draft is preserved and editable. Reconnect before submitting.</p>
        {/if}
        {#if batch}
          <div class="batch-summary">
            {#if batch.running}
              <p class="add-feedback" role="status">Adding {Math.min(batch.completed + 1, batch.total)} of {batch.total}…</p>
            {:else if batch.stopReason}
              <p class="add-feedback" role="status">{batch.stopReason}</p>
            {/if}
            {#if batch.results.length > 0}
              <ol class="batch-results" aria-label="Add outcomes">
                {#each batch.results as result}
                  <li class="batch-row is-{result.status}">
                    <span class="batch-status">{BATCH_STATUS_LABELS[result.status]}</span>
                    <span class="batch-url">{result.line}</span>
                    <span class="batch-note">{result.message}</span>
                  </li>
                {/each}
              </ol>
            {/if}
            {#if !batch.running && batchHasAmbiguous}
              <p class="add-feedback">Unconfirmed requests may already be in the daemon queue. Check the queue before resending.</p>
            {/if}
          </div>
        {:else if isAdding}
          <p class="add-feedback" role="status">Adding…</p>
        {:else if snapshot.addOutcome === "queued"}
          <p class="add-feedback" role="status">Added — daemon accepted. Row may appear after refresh.</p>
        {:else if snapshot.addOutcome === "pendingApproval"}
          <p class="add-feedback" role="status">Awaiting approval in the TUI — not queued yet.</p>
        {:else if snapshot.addOutcome === "duplicate"}
          <p class="add-feedback" role="status">Duplicate — daemon already tracks this URL; not queued.</p>
        {/if}
      </section>
    {/if}
    <!-- Settings panels live in #panel-settings below; drafts persist across tabs. -->

    <QueueScreen
      items={snapshot.items}
      mode={queueMode}
      connectionKey={snapshot.connectionSeq ?? snapshot.phase}
      controllingId={snapshot.controllingId ?? null}
      selectedPauseAvailable={snapshot.selectedPauseAvailable ?? false}
      selectedPause={snapshot.selectedPause ?? null}
      selectedRetire={snapshot.selectedRetire ?? null}
      onPauseSelected={(targets) => { void controller?.pauseSelected(targets); }}
      onRetireSelected={handleNativeRetireSelected}
      onDismissSelectedRetire={handleDismissSelectedRetire}
      onControl={handleNativeControl}
      onRetireRecord={handleNativeRetire}
      isManaged={isManaged}
      openingId={locationOpeningId}
      locationError={locationError}
      locationErrorId={locationErrorId}
      onOpenLocation={handleOpenLocation}
      onClearLocationError={handleClearLocationError}
      bulkAction={bulkAction}
      bulkSummary={bulkSummary}
      onBulkControl={handleBulkControl}
      bulkUncertainties={bulkUncertainties}
      bulkUncertaintyOverflow={bulkUncertaintyOverflow}
      onDismissBulkUncertainty={handleDismissBulkUncertainty}
      onDismissBulkUncertaintyOverflow={handleDismissBulkUncertaintyOverflow}
      hashIntentWarnings={hashIntentWarnings}
      hashIntentWarningOverflow={hashIntentWarningOverflow}
      onDismissHashIntentWarning={handleDismissHashIntentWarning}
      onDismissHashIntentWarningOverflow={handleDismissHashIntentWarningOverflow}
      hashes={hashes}
      hashesLoading={hashesLoading}
      hashError={hashError}
      onRefreshHashes={handleHashesRefresh}
    />
    </div>
    <div id="panel-settings" role="tabpanel" aria-labelledby="tab-settings" tabindex="0" hidden={activeTab !== "settings"}>
      <section class="add-panel" aria-label="Advanced connection">
        <details class="conn-advanced" open={snapshot.phase !== "connected"}>
          <summary class="conn-advanced-summary">Advanced: connect to another daemon</summary>
          <form class="conn-form" onsubmit={handleConnect}>
            <div class="field">
              <label class="field-label" for="daemon-endpoint">Daemon endpoint URL</label>
              <input
                id="daemon-endpoint"
                class="field-input"
                type="url"
                inputmode="url"
                autocomplete="off"
                spellcheck="false"
                required
                placeholder="https://daemon.example.com"
                bind:value={endpoint}
                aria-describedby="daemon-endpoint-help"
              />
              <p class="field-help" id="daemon-endpoint-help">Remote HTTPS, or loopback HTTP via SSH tunnel. Enter the actual daemon port.</p>
            </div>
            <div class="field">
              <label class="field-label" for="daemon-token">Bearer token</label>
              <input
                id="daemon-token"
                class="field-input"
                type="password"
                autocomplete="off"
                required
                placeholder="••••••••"
                bind:value={token}
                aria-invalid={snapshot.phase === "error" ? "true" : undefined}
                aria-describedby={snapshot.error ? "daemon-error" : undefined}
              />
              <p class="field-help">Sent to the daemon only; never stored.</p>
            </div>
            <div class="conn-actions">
              <button type="submit" class="btn" disabled={isConnecting || snapshot.refreshing && !isConnected}>
                {isConnecting ? "Connecting…" : "Connect"}
              </button>
            </div>
          </form>
        </details>
      </section>
      <section class="add-panel" aria-label="Global download speed">
        <form class="add-form" onsubmit={handleRateSave}>
          <div class="field add-field">
            <label class="field-label" for="global-rate">Global download limit (MB/s)</label>
            <input
              id="global-rate"
              class="field-input"
              type="text"
              inputmode="decimal"
              autocomplete="off"
              spellcheck="false"
              placeholder="e.g. 2.5, 0 unlimited"
              bind:value={rateDraft}
              oninput={() => { rateDirty = true; rateTouched = true; }}
              onblur={() => { rateTouched = true; }}
              disabled={rateInputDisabled}
              aria-describedby={rateDescribedBy}
              aria-invalid={rateInvalid ? "true" : "false"}
            />
            <p class="field-help" id="global-rate-help">Decimal MB/s; 0 means unlimited. Managed daemon only; polls never overwrite your edit.</p>
          </div>
          <div class="add-actions">
            <button
              type="submit"
              class="btn"
              disabled={!rateCanSave}
              aria-busy={rateSaving ? "true" : undefined}
            >
              {rateSaving ? "Saving…" : "Save limit"}
            </button>
          </div>
        </form>
        {#if rateLoading}
          <p class="add-feedback" role="status">Loading limit…</p>
        {:else if rateUnconfirmed}
          <p class="conn-error" id="global-rate-error" role="alert">Speed limit state could not be confirmed. Speed control is disabled until the app restarts to avoid unsafe writes.</p>
        {:else if rateError}
          <p class="conn-error" id="global-rate-error" role="alert">{rateError}</p>
          <div class="add-actions">
            <button type="button" class="btn" onclick={handleRateRetry} disabled={rateLoading}>
              Retry loading limit
            </button>
          </div>
        {:else if rateLocalError}
          <p class="conn-error" id="global-rate-error" role="alert">{rateLocalError}</p>
        {:else if !isManaged}
          <p class="add-feedback" role="note">Available only on the bundled daemon connection.</p>
        {:else if rateCurrentLabel}
          <p class="add-feedback" role="status">{rateCurrentLabel}</p>
        {/if}
      </section>
      <section class="add-panel" aria-label="Daemon max simultaneous downloads">
        <form class="add-form" onsubmit={handleMaxConcurrentSave}>
          <div class="field add-field">
            <label class="field-label" for="max-concurrent">Max simultaneous downloads</label>
            <select
              id="max-concurrent"
              class="field-input select-input"
              bind:value={maxConcurrentDraft}
              onchange={() => { maxConcurrentDirty = true; maxConcurrentTouched = true; }}
              disabled={maxConcurrentInputDisabled}
              aria-describedby={maxConcurrentDescribedBy}
              aria-invalid={maxConcurrentInvalid ? "true" : "false"}
            >
              <option value="" disabled>Select 1–10</option>
              {#each maxConcurrentOptions as option}
                <option value={String(option)}>{option}</option>
              {/each}
            </select>
            <p class="field-help" id="max-concurrent-help">Daemon setting (1–10; default {MAX_CONCURRENT_DOWNLOADS_DEFAULT}). Saved changes apply only after the daemon restarts. The app never restarts the daemon automatically; active transfers are unchanged.</p>
          </div>
          <div class="add-actions">
            <button
              type="submit"
              class="btn"
              disabled={!maxConcurrentCanSave}
              aria-busy={maxConcurrentSaving ? "true" : undefined}
            >
              {maxConcurrentSaving ? "Saving…" : "Save setting"}
            </button>
          </div>
        </form>
        {#if maxConcurrentLoading}
          <p class="add-feedback" role="status">Loading daemon setting…</p>
        {:else if maxConcurrentUnconfirmed}
          <p class="conn-error" id="max-concurrent-error" role="alert">Max simultaneous downloads could not be confirmed. This control is disabled until the app restarts to avoid unsafe writes; the daemon may have saved a value. Restart the daemon if you intended the change.</p>
        {:else if maxConcurrentError}
          <p class="conn-error" id="max-concurrent-error" role="alert">{maxConcurrentError}</p>
          <div class="add-actions">
            <button type="button" class="btn" onclick={handleMaxConcurrentRetry} disabled={maxConcurrentLoading}>
              Retry loading setting
            </button>
          </div>
        {:else if maxConcurrentLocalError}
          <p class="conn-error" id="max-concurrent-error" role="alert">{maxConcurrentLocalError}</p>
        {:else if !isManaged}
          <p class="add-feedback" role="note">Read-only on manual connections. Saving requires the bundled daemon.</p>
        {:else if maxConcurrentRestartPending}
          <p class="add-feedback" role="status">Saved {maxConcurrent}. Restart the daemon to apply; active transfers are unchanged.</p>
        {:else if maxConcurrentSavedLabel}
          <p class="add-feedback" role="status">{maxConcurrentSavedLabel}</p>
        {/if}
      </section>
      <section class="add-panel" aria-label="Default download folder">
        <form class="add-form" onsubmit={handleDownloadDirSave}>
          <div class="field add-field">
            <label class="field-label" for="download-dir">Default download folder</label>
            <input
              id="download-dir"
              class="field-input"
              type="text"
              autocomplete="off"
              spellcheck="false"
              placeholder="Empty means daemon current directory"
              bind:value={downloadDirDraft}
              oninput={() => { downloadDirDirty = true; downloadDirTouched = true; downloadDirRevision += 1; }}
              onblur={() => { downloadDirTouched = true; }}
              disabled={downloadDirInputDisabled}
              aria-describedby={downloadDirDescribedBy}
              aria-invalid={downloadDirInvalid ? "true" : "false"}
            />
            <p class="field-help" id="download-dir-help">Daemon folder for new downloads; empty means the daemon current directory. Saved immediately without a restart. Already queued downloads keep their add-time destination. Bundled daemon only: Browse opens the native folder picker on this machine, or type/paste the daemon-side path. The picker is disabled on manual connections because a remote daemon's filesystem is not this machine's.</p>
          </div>
          <div class="add-actions">
            <button
              type="button"
              class="btn"
              onclick={handleDownloadDirBrowse}
              disabled={downloadDirPickerDisabled}
              aria-busy={downloadDirPicking ? "true" : undefined}
              aria-describedby="download-dir-help"
              title={!isManaged ? "Folder picker needs the bundled daemon connection" : "Choose a folder with the native picker"}
            >
              {downloadDirPicking ? "Choosing…" : "Browse…"}
            </button>
            <button
              type="submit"
              class="btn"
              disabled={!downloadDirCanSave}
              aria-busy={downloadDirSaving ? "true" : undefined}
            >
              {downloadDirSaving ? "Saving…" : "Save folder"}
            </button>
          </div>
        </form>
        {#if downloadDirLoading}
          <p class="add-feedback" role="status">Loading download folder…</p>
        {:else if downloadDirUnconfirmed}
          <p class="conn-error" id="download-dir-error" role="alert">Default download folder could not be confirmed. Settings controls are disabled until the app restarts to avoid unsafe writes; the daemon may have saved a value.</p>
        {:else if downloadDirError}
          <p class="conn-error" id="download-dir-error" role="alert">{downloadDirError}</p>
          <div class="add-actions">
            <button type="button" class="btn" onclick={handleDownloadDirRetry} disabled={downloadDirLoading}>
              Retry loading folder
            </button>
          </div>
        {:else if downloadDirPickerVisibleError}
          <p class="conn-error" id="download-dir-error" role="alert">{downloadDirPickerError}</p>
        {:else if downloadDirLocalError}
          <p class="conn-error" id="download-dir-error" role="alert">{downloadDirLocalError}</p>
        {:else if !isManaged}
          <p class="add-feedback" role="note">Read-only on manual connections. Saving requires the bundled daemon; the folder picker is disabled because a remote daemon's filesystem is not this machine's.</p>
        {:else if downloadDirSavedLabel}
          <p class="add-feedback" role="status">{downloadDirSavedLabel}</p>
        {/if}
      </section>
      {#if !isConnected}
        <section class="add-panel" aria-label="Settings unavailable offline">
          <p class="add-feedback" role="note">Settings stay visible but are disabled offline. Connect the daemon to load speed, concurrency and folder values. Unsaved edits are preserved across reconnect and are only sent when you explicitly save them; the daemon is never restarted by switching tabs.</p>
        </section>
      {/if}
    </div>
    <CollisionDialog
      prompt={collisionPrompt}
      onchoose={handleCollisionChoose}
      onunsupported={handleCollisionUnsupported}
      ondismiss={handleCollisionDismiss}
    />
  {/if}
</main>

<style>
  .app {
    min-height: 100dvh;
  }

  /* ---- Branded header (native) ---- */
  /* One branded header on native screens, first in the column. Mirrors the
     QueueScreen sample topbar (same logo, mark, type); the
     only addition is the honest live connection badge. QueueScreen suppresses
     its own topbar for native/offline so this is never duplicated. */
  .topbar {
    position: relative;
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: var(--space-xs) var(--space-md);
    max-width: 72rem;
    margin-inline: auto;
    padding: var(--space-md) var(--space-md) var(--space-sm);
    border-bottom: 1px solid var(--color-rule);
    min-width: 0;
  }

  .topbar > *:not(.starfield) {
    position: relative;
    z-index: 1;
  }

  .starfield {
    position: absolute;
    inset: 0;
    pointer-events: none;
    z-index: 0;
    opacity: 0.5;
    background-image:
      radial-gradient(circle at 13% 62%, var(--color-ink-2) 0 1px, transparent 1.4px),
      radial-gradient(circle at 71% 28%, var(--color-rule-2) 0 1px, transparent 1.4px),
      radial-gradient(circle at 88% 70%, var(--color-rule-2) 0 1px, transparent 1.4px);
  }

  .brand {
    display: flex;
    align-items: center;
    gap: var(--space-sm);
    min-width: 0;
  }

  .brand-logo {
    display: block;
    height: clamp(2.75rem, 6.4vw, 4.25rem);
    width: auto;
    flex: none;
    mix-blend-mode: screen;
  }

  .brand-divider {
    width: 1px;
    align-self: stretch;
    min-height: 1.75rem;
    background: var(--color-rule-2);
    flex: none;
  }

  .brand-text {
    display: flex;
    flex-direction: column;
    gap: 0.1rem;
    min-width: 0;
  }

  .wordmark {
    margin: 0;
    font-family: var(--font-ui);
    font-weight: 700;
    font-size: var(--text-md);
    font-style: normal;
    letter-spacing: -0.01em;
    line-height: 1.2;
    color: var(--color-ink);
    white-space: nowrap;
  }

  .section-name {
    font-family: var(--font-mono);
    font-size: var(--text-xs);
    color: var(--color-neutral);
    text-transform: uppercase;
    letter-spacing: 0.14em;
    white-space: nowrap;
  }

  /* Primary tabs: Downloads default, Settings via Lunarz-inspired gear.
     Single-line affordances at 320–414px; no wrapping labels. */
  .tabs {
    display: flex;
    gap: var(--space-2xs);
    margin-left: var(--space-sm);
    min-width: 0;
  }

  .tab {
    min-height: var(--control-h);
    display: inline-flex;
    align-items: center;
    gap: var(--space-2xs);
    font-family: var(--font-mono);
    font-size: var(--text-xs);
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.08em;
    color: var(--color-neutral);
    background: transparent;
    border: 1px solid var(--color-rule);
    border-radius: 0;
    padding: 0 var(--space-sm);
    white-space: nowrap;
    cursor: pointer;
  }

  .tab-gear {
    flex: none;
    display: block;
  }

  .tab[data-active="true"] {
    color: var(--color-ink);
    border-color: var(--color-accent);
    background: var(--color-accent-wash);
  }

  @media (hover: hover) {
    .tab:hover {
      border-color: var(--color-ink-2);
      color: var(--color-ink);
    }
  }

  .conn-badge {
    display: inline-flex;
    align-items: center;
    gap: var(--space-xs);
    margin-left: auto;
    font-family: var(--font-mono);
    font-size: var(--text-xs);
    text-transform: uppercase;
    letter-spacing: 0.1em;
    color: var(--color-neutral);
    border: 1px solid var(--color-rule-2);
    border-radius: 0;
    padding: var(--space-2xs) var(--space-sm);
    white-space: nowrap;
  }

  .conn-badge-dot {
    width: 0.5rem;
    height: 0.5rem;
    background: var(--color-neutral);
    border-radius: 1px;
    flex: none;
  }

  .conn-badge.is-live {
    color: var(--color-ink);
    border-color: var(--color-accent);
  }

  .conn-badge.is-live .conn-badge-dot {
    background: var(--color-ok);
  }

  .conn-badge.is-busy .conn-badge-dot {
    background: var(--color-muted);
  }

  .conn-badge.is-error {
    color: var(--color-error);
    border-color: var(--color-error);
  }

  .conn-badge.is-error .conn-badge-dot {
    background: var(--color-error);
  }

  .conn-panel {
    max-width: 72rem;
    margin-inline: auto;
    padding: var(--space-md) var(--space-md) 0;
    min-width: 0;
    display: flex;
    flex-direction: column;
    gap: var(--space-sm);
  }

  .conn-advanced {
    min-width: 0;
  }

  .conn-advanced-summary {
    font-family: var(--font-mono);
    font-size: var(--text-xs);
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.1em;
    color: var(--color-ink);
    cursor: pointer;
    min-height: var(--control-h);
    display: list-item;
    align-items: center;
  }

  .conn-advanced .conn-form {
    margin-top: var(--space-sm);
  }

  .conn-form {
    display: flex;
    flex-direction: column;
    gap: var(--space-sm);
    position: relative;
    border: 1px solid var(--color-rule);
    border-radius: 0;
    background: var(--color-paper);
    padding: var(--space-md);
    min-width: 0;
  }

  .field {
    display: flex;
    flex-direction: column;
    gap: var(--space-2xs);
    min-width: 0;
  }

  .field-label {
    font-family: var(--font-mono);
    font-size: var(--text-xs);
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.1em;
    color: var(--color-ink);
  }

  .field-input {
    box-sizing: border-box;
    min-height: var(--control-h);
    font: inherit;
    font-size: var(--text-base);
    color: var(--color-ink);
    background: var(--color-paper);
    border: 1px solid var(--color-rule-2);
    border-radius: 0;
    outline: 2px solid transparent;
    outline-offset: 1px;
    padding: 0 var(--space-md);
    width: 100%;
    min-width: 0;
  }

  .field-input::placeholder {
    color: var(--color-neutral);
  }

  @media (hover: hover) {
    .field-input:hover {
      background: var(--color-paper-2);
    }
  }

  .field-help {
    margin: 0;
    min-height: 1lh;
    font-size: var(--text-sm);
    color: var(--color-muted);
  }

  .field-input[aria-invalid="true"] {
    border-color: var(--color-error);
  }

  .conn-error {
    margin: 0;
    font-size: var(--text-sm);
    line-height: 1.5;
    color: var(--color-error);
    border: 1px solid var(--color-error);
    border-radius: 0;
    background: var(--color-error-wash);
    padding: var(--space-sm) var(--space-md);
    overflow-wrap: anywhere;
    min-width: 0;
  }

  .conn-actions {
    display: flex;
    flex-wrap: wrap;
    gap: var(--space-xs);
  }

  .add-panel {
    max-width: 72rem;
    margin-inline: auto;
    padding: var(--space-md) var(--space-md) 0;
    min-width: 0;
  }

  .add-form {
    display: flex;
    flex-direction: column;
    gap: var(--space-sm);
    position: relative;
    border: 1px solid var(--color-rule);
    border-radius: 0;
    background: var(--color-paper);
    padding: var(--space-md);
    min-width: 0;
  }

  /* Corner-bracket ticks on the connection/add panels — echoes the
     square monochrome queue screen without a second twin frame. */
  .conn-form::before,
  .add-form::before {
    content: "";
    position: absolute;
    top: 5px;
    right: 5px;
    width: 15px;
    height: 15px;
    border-top: 1px solid var(--color-rule-2);
    border-right: 1px solid var(--color-rule-2);
    pointer-events: none;
  }

  .conn-form::after,
  .add-form::after {
    content: "";
    position: absolute;
    bottom: 5px;
    left: 5px;
    width: 15px;
    height: 15px;
    border-bottom: 1px solid var(--color-rule-2);
    border-left: 1px solid var(--color-rule-2);
    pointer-events: none;
  }

  .add-field {
    flex: 1 1 auto;
  }

  .hash-field {
    border-top: 1px solid var(--color-rule);
    padding-top: var(--space-sm);
  }

  .hash-check {
    display: flex;
    align-items: flex-start;
    gap: var(--space-xs);
    min-height: var(--control-h);
    cursor: pointer;
    min-width: 0;
  }

  .hash-check-text {
    font-family: var(--font-mono);
    font-size: var(--text-xs);
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.08em;
    color: var(--color-ink);
    overflow-wrap: anywhere;
    min-width: 0;
  }

  .hash-input {
    width: 1.125rem;
    height: 1.125rem;
    flex: none;
    margin-top: 0.125rem;
    accent-color: var(--color-accent);
  }

  .hash-input:disabled {
    cursor: not-allowed;
    opacity: 0.55;
  }

  .hash-check:has(.hash-input:disabled) {
    cursor: not-allowed;
  }

  .hash-check:has(.hash-input:disabled) .hash-check-text {
    color: var(--color-neutral);
  }

  /* Compact hash toggles: side-by-side on desktop, stacked on narrow. */
  .hash-controls {
    display: flex;
    flex-wrap: wrap;
    gap: var(--space-xs) var(--space-md);
    min-width: 0;
  }

  .hash-controls .hash-check {
    flex: 1 1 16rem;
    min-height: var(--control-h);
  }

  .url-lines {
    min-height: 12rem;
    padding-block: var(--space-sm);
    font-family: var(--font-mono);
    font-size: var(--text-sm);
    line-height: 1.5;
    resize: vertical;
  }

  @media (min-width: 60rem) {
    .url-lines {
      min-height: 14rem;
    }
  }

  .select-input {
    cursor: pointer;
  }

  .select-input:disabled {
    cursor: not-allowed;
  }

  .batch-summary {
    margin-top: var(--space-sm);
    min-width: 0;
  }

  .admission-notices {
    margin-top: var(--space-sm);
    border: 1px solid var(--color-rule);
    border-radius: 0;
    background: var(--color-paper);
    padding: var(--space-sm) var(--space-md);
    min-width: 0;
  }

  .admission-list {
    list-style: none;
    margin: var(--space-xs) 0 0;
    padding: 0;
    border-top: 1px solid var(--color-rule);
    min-width: 0;
  }

  .admission-row {
    display: flex;
    flex-direction: column;
    gap: var(--space-2xs);
    padding-block: var(--space-sm);
    border-bottom: 1px solid var(--color-rule);
    min-width: 0;
  }

  .admission-row:last-child {
    border-bottom: 0;
  }

  .admission-meta {
    margin: 0;
    font-family: var(--font-mono);
    font-size: var(--text-xs);
    font-weight: 600;
    letter-spacing: 0.06em;
    text-transform: uppercase;
    color: var(--color-ink);
    overflow-wrap: anywhere;
    min-width: 0;
  }

  .admission-status {
    margin: 0;
    font-size: var(--text-sm);
    line-height: 1.5;
    color: var(--color-muted);
    overflow-wrap: anywhere;
    min-width: 0;
  }

  .admission-link-warning {
    margin: 0;
    font-size: var(--text-sm);
    line-height: 1.5;
    color: var(--color-ink-2);
    overflow-wrap: anywhere;
    min-width: 0;
  }

  .admission-link-reveal {
    box-sizing: border-box;
    margin: 0;
    padding: var(--space-xs) var(--space-sm);
    border: 1px solid var(--color-rule-2);
    background: var(--color-paper-2);
    min-width: 0;
    max-width: 100%;
  }

  .admission-link-value {
    margin: 0;
    font-family: var(--font-mono);
    font-size: var(--text-sm);
    line-height: 1.5;
    color: var(--color-ink);
    white-space: pre-wrap;
    overflow-wrap: anywhere;
    word-break: break-word;
    min-width: 0;
  }

  .admission-row .conn-error {
    margin: 0;
  }

  .admission-row .add-actions {
    margin-top: var(--space-2xs);
  }

  .batch-results {
    list-style: none;
    margin: var(--space-xs) 0 0;
    padding: 0;
    border-top: 1px solid var(--color-rule);
    min-width: 0;
  }

  .batch-row {
    display: grid;
    grid-template-columns: minmax(0, max-content) minmax(0, 1fr);
    column-gap: var(--space-sm);
    row-gap: var(--space-2xs);
    padding-block: var(--space-xs);
    border-bottom: 1px solid var(--color-rule);
    min-width: 0;
  }

  .batch-status {
    font-family: var(--font-mono);
    font-size: var(--text-xs);
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.08em;
    color: var(--color-muted);
    white-space: nowrap;
  }

  .batch-url {
    font-family: var(--font-mono);
    font-size: var(--text-sm);
    color: var(--color-ink);
    overflow-wrap: anywhere;
    min-width: 0;
  }

  .batch-note {
    grid-column: 1 / -1;
    font-size: var(--text-sm);
    color: var(--color-muted);
    overflow-wrap: anywhere;
    min-width: 0;
  }

  .batch-row.is-queued .batch-status {
    color: var(--color-ok);
  }

  .batch-row.is-invalid .batch-status,
  .batch-row.is-failed .batch-status,
  .batch-row.is-ambiguous .batch-status {
    color: var(--color-error);
  }

  @media (max-width: 40rem) {
    .batch-row {
      grid-template-columns: minmax(0, 1fr);
    }
  }

  .field-input:disabled {
    opacity: 0.55;
    cursor: not-allowed;
  }

  .add-actions {
    display: flex;
    flex-wrap: wrap;
    gap: var(--space-xs);
  }

  .add-feedback {
    margin: var(--space-sm) 0 0;
    font-size: var(--text-sm);
    line-height: 1.5;
    color: var(--color-muted);
    overflow-wrap: anywhere;
    min-width: 0;
  }

  .btn[aria-busy="true"] {
    cursor: progress;
  }

  .btn {
    min-height: var(--control-h);
    display: inline-flex;
    align-items: center;
    justify-content: center;
    font: inherit;
    font-family: var(--font-mono);
    font-size: var(--text-xs);
    font-weight: 600;
    letter-spacing: 0.04em;
    text-transform: uppercase;
    color: var(--color-ink);
    background: var(--color-paper-2);
    border: 1px solid var(--color-rule-2);
    border-radius: 0;
    padding: 0 var(--space-md);
    white-space: nowrap;
    cursor: pointer;
  }

  .btn[type="submit"] {
    color: var(--color-accent-ink);
    background: var(--color-accent);
    border-color: var(--color-accent);
  }

  .btn:disabled {
    opacity: 0.55;
    cursor: not-allowed;
  }

  @media (hover: hover) {
    .btn:hover:not(:disabled) {
      border-color: var(--color-ink-2);
    }
  }

  .btn:active:not(:disabled) {
    transform: translateY(1px);
  }

  :focus {
    outline: none;
  }
  :focus-visible {
    outline: 2px solid var(--color-focus);
    outline-offset: 2px;
  }

  @media (min-width: 60rem) {
    .conn-form {
      display: grid;
      grid-template-columns: minmax(0, 1fr) minmax(0, 1fr);
      align-items: end;
    }
    .conn-error,
    .conn-actions {
      grid-column: 1 / -1;
    }
  }

  /* Tabpanels: hidden attribute hides inactive tab without unmounting drafts. */
  #panel-downloads[hidden],
  #panel-settings[hidden] {
    display: none;
  }

  /* Narrow screens: tabs stay single-line; header wraps, badge drops below. */
  @media (max-width: 30rem) {
    .topbar {
      align-items: flex-start;
    }
    .tabs {
      order: 3;
      flex: 1 1 100%;
      margin-left: 0;
    }
    .conn-badge {
      margin-left: 0;
    }
  }

  @media (prefers-reduced-motion: reduce) {
    *,
    *::before,
    *::after {
      animation-duration: 150ms !important;
      transition-duration: 150ms !important;
    }
  }
</style>
