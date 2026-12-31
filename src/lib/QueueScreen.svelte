<script lang="ts">
  import { filterQueue, formatEta, formatSizePair, formatSpeed, groupByStatus, isAllVisibleChecked, isSomeVisibleChecked, lifecycleLabel, lifecycleSuffix, progressRatio, visibleCheckedIds } from "./queue/queue";
  import { captureVisibleSelection, pruneSelectedGenerations, queueRowInspectLabel, toggleSelectedGeneration, validRecordIncarnation, visibleRequestOrdinals, type SelectedPauseTarget } from "./queue/selected-pause";
  import { captureSelectedRemovalTargets, toggleSelectedRemoval, type SelectedRemovalTarget } from "./queue/selected-removal";
  import type { BulkAction, BulkSummary, BulkUncertainty, HashIntentWarning, QueueItem, RecordRetireTarget, StatusFilter } from "./queue/types";
  import { STATUS_ORDER } from "./queue/types";
  import { findDownloadHash, hashCopyValue, hashDisplayForRow, isHashComplete } from "./queue/hashes";
  import type { DownloadHash } from "./queue/hashes";
  import { untrack } from "svelte";
  import logoUrl from "../assets/surge-logo.webp";

  let {
    items,
    mode,
    controllingId = null,
    selectedPauseAvailable = false,
    selectedPause = null,
    selectedRetire = null,
    onPauseSelected = undefined,
    onRetireSelected = undefined,
    onDismissSelectedRetire = undefined,
    onControl = undefined,
    onRetireRecord = undefined,
    isManaged = false,
    openingId = null,
    locationError = null,
    locationErrorId = null,
    onOpenLocation = undefined,
    onClearLocationError = undefined,
    bulkAction = null,
    bulkSummary = null,
    onBulkControl = undefined,
    bulkUncertainties = [],
    bulkUncertaintyOverflow = 0,
    onDismissBulkUncertainty = undefined,
    onDismissBulkUncertaintyOverflow = undefined,
    hashIntentWarnings = [],
    hashIntentWarningOverflow = 0,
    onDismissHashIntentWarning = undefined,
    onDismissHashIntentWarningOverflow = undefined,
    hashes = [],
    hashesLoading = false,
    hashError = null,
    onRefreshHashes = undefined,
    connectionKey = null,
  }: {
    items: QueueItem[];
    mode: "offline" | "sample" | "native";
    controllingId?: string | null;
    selectedPauseAvailable?: boolean;
    selectedPause?: { running: boolean; previousConnection?: boolean; results: Array<{ id: string; addedAt: number; name: string; status: "acknowledged" | "unconfirmed" | "not-attempted" }> } | null;
    selectedRetire?: { running: boolean; previousConnection?: boolean; notice?: string; results: Array<{ index: number; status: "requesting" | "acknowledged" | "unconfirmed" | "not-attempted" }> } | null;
    onPauseSelected?: (targets: SelectedPauseTarget[]) => void;
    onRetireSelected?: (targets: ReadonlyArray<SelectedRemovalTarget>) => void;
    onDismissSelectedRetire?: () => void;
    onControl?: (action: "pause" | "resume", id: string) => void;
    onRetireRecord?: (target: RecordRetireTarget) => void;
    isManaged?: boolean;
    openingId?: string | null;
    locationError?: string | null;
    locationErrorId?: string | null;
    onOpenLocation?: (id: string) => void;
    onClearLocationError?: () => void;
    bulkAction?: BulkAction | null;
    bulkSummary?: BulkSummary | null;
    onBulkControl?: (action: BulkAction) => void;
    bulkUncertainties?: BulkUncertainty[];
    bulkUncertaintyOverflow?: number;
    onDismissBulkUncertainty?: (id: number) => void;
    onDismissBulkUncertaintyOverflow?: () => void;
    hashIntentWarnings?: HashIntentWarning[];
    hashIntentWarningOverflow?: number;
    onDismissHashIntentWarning?: (id: number) => void;
    onDismissHashIntentWarningOverflow?: () => void;
    hashes?: DownloadHash[];
    hashesLoading?: boolean;
    hashError?: string | null;
    onRefreshHashes?: () => void;
    /** UI-only connection generation: reset bulk-checked set when it changes.
     * App passes snapshot.connectionSeq (mirrors the controller connection
     * epoch, not the Rust backend epoch); sample/offline callers leave it
     * null and rely on mode changes instead. Never a daemon identifier. */
    connectionKey?: string | number | null;
  } = $props();

  let copiedKind = $state<"md5" | "sha256" | null>(null);
  let copyError = $state<string | null>(null);

  async function copyDigest(value: string, kind: "md5" | "sha256") {
    if (!value) return;
    copyError = null;
    try {
      const nav = globalThis.navigator as unknown as { clipboard?: { writeText: (t: string) => Promise<void> } } | undefined;
      if (nav?.clipboard?.writeText) {
        await nav.clipboard.writeText(value);
      } else {
        // Fallback for non-secure contexts: selectable text remains; report
        // that automatic copy is unavailable rather than failing silently.
        copyError = "Automatic copy unavailable — select the digest manually.";
        copiedKind = null;
        return;
      }
      copiedKind = kind;
    } catch {
      copyError = "Copy failed — select the digest manually.";
      copiedKind = null;
    }
  }

  // Clear copy feedback when the selection moves so a stale “Copied” never
  // reads as the new row's state.
  $effect(() => {
    const _sel = selectedId;
    untrack(() => {
      copiedKind = null;
      copyError = null;
    });
  });

  function rowIncarnation(row: QueueItem | undefined | null): string | null {
    const value = row?.incarnation;
    return validRecordIncarnation(value) ? value : null;
  }

  function validSelectedRemovalConnectionKey(value: unknown): value is number {
    return (
      typeof value === "number" &&
      Number.isSafeInteger(value) &&
      value > 0 &&
      value < Number.MAX_SAFE_INTEGER
    );
  }

  function pruneCheckedRemovals(
    checked: Map<string, SelectedRemovalTarget>,
    liveRows: readonly QueueItem[],
  ): Map<string, SelectedRemovalTarget> {
    const liveIds = new Set(liveRows.map((row) => row.id));
    return new Map([...checked].filter(([id]) => liveIds.has(id)));
  }

  function selectedRemovalTargetsStillCurrent(
    targets: ReadonlyArray<SelectedRemovalTarget>,
    connection: number,
    currentRows: readonly QueueItem[],
  ): boolean {
    if (!validSelectedRemovalConnectionKey(connection)) return false;
    const checked = new Map<string, SelectedRemovalTarget>();
    for (const target of targets) checked.set(target.id, target);
    const current = captureSelectedRemovalTargets(checked, currentRows, connection);
    if (current.length !== targets.length) return false;
    return current.every((target, index) => {
      const expected = targets[index];
      return (
        expected !== undefined &&
        target.id === expected.id &&
        target.incarnation === expected.incarnation &&
        target.connectionKey === expected.connectionKey
      );
    });
  }

  interface PendingSelectedRemoval {
    targets: ReadonlyArray<SelectedRemovalTarget>;
    connectionKey: number;
  }

  function unresolvedActionLabel(action: BulkUncertainty["action"]): string {
    if (action === "pauseAll") return "Pause all";
    if (action === "resumeAll") return "Resume all";
    return "record removal";
  }

  let rows = $state<QueueItem[]>(items.map((i) => ({ ...i })));
  let query = $state("");
  let statusFilter = $state<StatusFilter>("all");
  let selectedId = $state<string | null>(rows.length > 0 ? rows[0].id : null);
  let selectedIncarnation = $state<string | null>(rowIncarnation(rows[0]));
  let pendingRemove = $state<RecordRetireTarget | null>(null);

  // Bulk-checked set is independent from detail selection `selectedId`:
  // checkbox = selected-action intent, row button/detail
  // pane = inspection. Visible scope only; hidden ids survive filtering but
  // are counted separately and never touched by select-all.
  let checkedGenerations = $state<Map<string, number>>(new Map());
  // Selected removal identity is captured separately from Pause's addedAt
  // generation. Entries are immutable copies made only at checkbox/check-all
  // time; later snapshots never refresh them.
  let checkedRemovals = $state<Map<string, SelectedRemovalTarget>>(new Map());
  let pendingSelectedRemoval = $state.raw<PendingSelectedRemoval | null>(null);
  const checked = $derived(new Set(checkedGenerations.keys()));
  let selectAllEl = $state<HTMLInputElement | null>(null);

  // Sync from items only: track `items`, write rows/selection untracked so
  // local row actions (pause/remove/select) never retrigger this effect.
  $effect(() => {
    const next = items.map((i) => ({ ...i }));
    untrack(() => {
      rows = next;
      const current = selectedId;
      if (next.length > 0 && (current === null || !next.some((r) => r.id === current))) {
        selectedId = next[0].id;
        selectedIncarnation = rowIncarnation(next[0]);
      }
      if (next.length === 0) {
        selectedId = null;
        selectedIncarnation = null;
      }
      // Never rewrite selectedIncarnation for the same selected ID: a
      // same-ID replacement must remain stale rather than silently retarget.
      // Prune checked ids for records that no longer exist. Hidden-by-filter
      // ids survive (explicit scope); removed ids never do. Removal identity
      // entries keep their captured values when the same id is still present,
      // so a same-ID replacement stays stale rather than being refreshed.
      checkedGenerations = pruneSelectedGenerations(checkedGenerations, next);
      checkedRemovals = pruneCheckedRemovals(checkedRemovals, next);
    });
  });

  // Reset bulk-checked set on connection change. Tracks the explicit
  // `connectionKey` when provided (App passes snapshot.connectionSeq, the
  // UI-only generation that bumps on every connect/disconnect even when
  // phase repeats with overlapping ids), falling back to `mode` so
  // sample/offline callers without a key still reset. Not the Rust epoch.
  $effect(() => {
    const _key = connectionKey ?? mode;
    untrack(() => {
      checkedGenerations = new Map();
      checkedRemovals = new Map();
    });
  });

  // Pending selected removal confirmation is bound to the frozen targets and
  // connection generation captured when Remove was pressed. Filter and
  // checkbox changes do not touch it; connection changes, removal, duplicate
  // IDs, or same-ID incarnation replacement fail closed without IPC.
  $effect(() => {
    const pending = pendingSelectedRemoval;
    const _mode = mode;
    const _connection = connectionKey;
    const _rows = rows;
    if (pending === null) return;
    untrack(() => {
      if (
        _mode !== "native" ||
        !validSelectedRemovalConnectionKey(_connection) ||
        _connection !== pending.connectionKey ||
        !selectedRemovalTargetsStillCurrent(pending.targets, pending.connectionKey, _rows)
      ) {
        pendingSelectedRemoval = null;
        focusRemoveSelectedButton();
      }
    });
  });

  // Pending two-click removal captures ID+incarnation+connection at the
  // confirmation click. It survives same-row refresh only when that exact
  // identity is still present; selection change, row replacement, connection
  // change, leaving native mode, or explicit Cancel fails closed.
  $effect(() => {
    const _sel = selectedId;
    const _mode = mode;
    const _connection = connectionKey;
    const _items = items;
    untrack(() => {
      const pending = pendingRemove;
      if (pending === null) return;
      if (_mode !== "native" || _sel !== pending.id || _connection !== pending.connectionKey) {
        pendingRemove = null;
        return;
      }
      const matching = _items.filter((item) => item.id === pending.id);
      if (matching.length !== 1 || rowIncarnation(matching[0]) !== pending.incarnation) {
        pendingRemove = null;
      }
    });
  });

  // A location error belongs to its origin id; it renders only when the
  // current selection equals that origin, so a stale message never reads as
  // the new row's state. Moving away from the origin clears the stale error;
  // returning to the origin preserves it for display. No paths ever enter.
  $effect(() => {
    const _sel = selectedId;
    untrack(() => {
      if (_sel === undefined || _sel === null) return;
      const origin = locationErrorId ?? null;
      const msg = locationError ?? null;
      if (msg === null || origin === null) {
        // Generic (non-row) errors clear on any move to avoid stale text.
        if (msg !== null) onClearLocationError?.();
        return;
      }
      if (origin !== _sel) onClearLocationError?.();
    });
  });

  const groups = $derived(groupByStatus(rows));
  const filtered = $derived(filterQueue(rows, query, statusFilter));
  const requestOrdinals = $derived(visibleRequestOrdinals(selectedPause?.results ?? [], rows, filtered, selectedPause?.previousConnection ?? false));
  const selected = $derived(rows.find((r) => r.id === selectedId) ?? null);
  const selectedRemoveAvailable = $derived(
    selected !== null &&
    selectedIncarnation !== null &&
    rowIncarnation(selected) === selectedIncarnation,
  );
  const activeSpeed = $derived(rows.filter((r) => r.status === "active").reduce((n, r) => n + r.speedBps, 0));
  const bulkBusy = $derived(bulkAction !== null);
  // One shared exclusion for row and bulk actions: exactly one action from
  // either surface may be in flight at a time.
  const controlsBusy = $derived(
    (controllingId !== null && controllingId !== undefined) ||
      bulkBusy ||
      (selectedPause?.running ?? false) ||
      (selectedRetire?.running ?? false),
  );

  // Multi-select derivations: visible-row scope only, honest count, no guess.
  const visibleIds = $derived(filtered.map((r) => r.id));
  const checkedVisibleIdList = $derived(visibleCheckedIds(checked, visibleIds));
  const checkedCount = $derived(checkedVisibleIdList.length);
  const checkedVisibleTargets = $derived(captureVisibleSelection(checkedGenerations, filtered));
  const selectionHasUnknownGeneration = $derived(checkedVisibleTargets.length !== checkedCount);
  const allVisibleChecked = $derived(isAllVisibleChecked(checked, visibleIds));
  const someVisibleChecked = $derived(isSomeVisibleChecked(checked, visibleIds));
  const hiddenCheckedCount = $derived(checked.size - checkedCount);
  const selectedRemovalConnectionKey = $derived(
    validSelectedRemovalConnectionKey(connectionKey) ? connectionKey : null,
  );
  const checkedRemovalTargets = $derived(
    selectedRemovalConnectionKey === null
      ? []
      : captureSelectedRemovalTargets(checkedRemovals, filtered, selectedRemovalConnectionKey),
  );
  const selectedRemovalPartial = $derived(
    checkedCount > 0 && checkedRemovalTargets.length !== checkedCount,
  );
  const selectedRetireRunning = $derived(selectedRetire?.running === true);
  const selectedRetireUnresolved = $derived(
    selectedRetire != null &&
      (selectedRetire.running ||
        selectedRetire.previousConnection === true ||
        selectedRetire.results.some((result) => result.status !== "acknowledged")),
  );
  const selectedRemoveDisabledReason = $derived.by(() => {
    if (mode !== "native") {
      return "Selected Remove is available only on a connected native daemon queue.";
    }
    if (onRetireSelected === undefined) {
      return "Selected Remove is unavailable because the daemon action is not connected.";
    }
    if (pendingSelectedRemoval !== null) {
      return "Confirm or cancel the current selected removal request before choosing another.";
    }
    if (selectedRetireRunning) {
      return "Selected removal is already in progress. Wait for it to settle.";
    }
    if (selectedRetireUnresolved) {
      return "Dismiss the previous selected removal result before starting another; it may have already happened and is not retried automatically.";
    }
    if (controlsBusy) {
      return "Another queue action is in progress. Wait for it to settle before removing selected records.";
    }
    if (selectedRemovalConnectionKey === null) {
      return "Selected Remove needs a current queue snapshot with a connection epoch.";
    }
    if (checkedCount === 0) {
      return "Select at least one visible row to enable Remove.";
    }
    if (checkedCount > 100) {
      return "Selected Remove applies to up to 100 visible selected records at a time.";
    }
    if (selectedRemovalPartial) {
      return "Selected Remove requires a complete supported immutable record identity for every visible selected row. Nothing was removed.";
    }
    return null;
  });
  const selectedRemoveDisabled = $derived(selectedRemoveDisabledReason !== null);
  const pendingSelectedRemovalValid = $derived(
    pendingSelectedRemoval !== null && pendingSelectedRemovalIsCurrent(pendingSelectedRemoval),
  );

  // Indeterminate select-all: some but not all visible rows checked.
  $effect(() => {
    const el = selectAllEl;
    if (!el) return;
    el.indeterminate = someVisibleChecked && !allVisibleChecked;
  });

  function toggleCheck(id: string, next: boolean) {
    const row = rows.find(row => row.id === id);
    if (!row) return;
    const alreadyChecked = checkedGenerations.has(id);
    checkedGenerations = toggleSelectedGeneration(checkedGenerations, row, next);
    // No-recapture: a redundant check must not capture a later snapshot's
    // incarnation for a row checked while its identity was missing/invalid.
    if (next && alreadyChecked) return;
    const removalKey = typeof connectionKey === "number" ? connectionKey : 0;
    checkedRemovals = toggleSelectedRemoval(checkedRemovals, row, next, removalKey);
  }

  function toggleSelectAll(next: boolean) {
    let updatedGenerations = checkedGenerations;
    let updatedRemovals = checkedRemovals;
    const removalKey = typeof connectionKey === "number" ? connectionKey : 0;
    for (const row of filtered) {
      const alreadyChecked = checkedGenerations.has(row.id) || updatedGenerations.has(row.id);
      updatedGenerations = toggleSelectedGeneration(updatedGenerations, row, next);
      if (next && alreadyChecked) continue;
      updatedRemovals = toggleSelectedRemoval(updatedRemovals, row, next, removalKey);
    }
    checkedGenerations = updatedGenerations;
    checkedRemovals = updatedRemovals;
  }

  function pendingSelectedRemovalIsCurrent(pending: PendingSelectedRemoval): boolean {
    if (mode !== "native") return false;
    const key = connectionKey;
    if (!validSelectedRemovalConnectionKey(key) || key !== pending.connectionKey) return false;
    return selectedRemovalTargetsStillCurrent(pending.targets, pending.connectionKey, rows);
  }

  function focusRemoveSelectedButton() {
    queueMicrotask(() => {
      const trigger = document.getElementById("queue-remove-selected") as HTMLButtonElement | null;
      if (trigger !== null && !trigger.disabled) {
        trigger.focus();
        return;
      }
      const selectAll = selectAllEl;
      if (selectAll !== null && !selectAll.disabled) {
        selectAll.focus();
        return;
      }
      const search = document.getElementById("queue-search") as HTMLInputElement | null;
      if (search !== null && !search.disabled) {
        search.focus();
      }
    });
  }

  function openSelectedRemoval() {
    const key = connectionKey;
    if (
      mode !== "native" ||
      selectedRemoveDisabled ||
      onRetireSelected === undefined ||
      !validSelectedRemovalConnectionKey(key) ||
      checkedRemovalTargets.length === 0 ||
      checkedRemovalTargets.length !== checkedCount
    ) return;
    const frozenTargets = Object.freeze(
      checkedRemovalTargets.map((target) => Object.freeze({ ...target })),
    );
    pendingSelectedRemoval = { targets: frozenTargets, connectionKey: key };
    queueMicrotask(() => document.getElementById("queue-selected-remove-confirm")?.focus());
  }

  function cancelSelectedRemoval() {
    if (pendingSelectedRemoval === null) return;
    pendingSelectedRemoval = null;
    focusRemoveSelectedButton();
  }

  function handleWindowKeydown(event: KeyboardEvent) {
    if (event.key !== "Escape" || pendingSelectedRemoval === null) return;
    event.preventDefault();
    cancelSelectedRemoval();
  }

  function confirmSelectedRemoval() {
    const pending = pendingSelectedRemoval;
    if (
      pending === null ||
      controlsBusy ||
      selectedRetireUnresolved ||
      onRetireSelected === undefined
    ) return;
    if (!pendingSelectedRemovalIsCurrent(pending)) {
      pendingSelectedRemoval = null;
      focusRemoveSelectedButton();
      return;
    }
    pendingSelectedRemoval = null;
    onRetireSelected(pending.targets);
    queueMicrotask(() => {
      const results = document.getElementById("queue-selected-retire-results");
      if (results !== null) results.focus();
      else focusRemoveSelectedButton();
    });
  }

  function dismissSelectedRetireResults() {
    if (
      selectedRetire == null ||
      selectedRetire.running ||
      onDismissSelectedRetire === undefined
    ) return;
    onDismissSelectedRetire();
    focusRemoveSelectedButton();
  }

  function selectedRetireStatusLabel(
    status: "requesting" | "acknowledged" | "unconfirmed" | "not-attempted",
  ): string {
    if (status === "requesting") return "Requesting…";
    if (status === "acknowledged") {
      return "REQUESTED — acknowledgement only, not confirmation the record was removed";
    }
    if (status === "unconfirmed") {
      return "Unconfirmed — may already have happened; do not retry automatically";
    }
    return "Not attempted — no request was sent for this captured record";
  }

  function setStatus(id: string, status: QueueItem["status"]) {
    rows = rows.map((r) => (r.id === id ? { ...r, status, speedBps: status === "active" ? r.speedBps : 0 } : r));
  }

  function removeRow(id: string) {
    const next = rows.filter((r) => r.id !== id);
    if (next.length === rows.length) return;
    rows = next;
    // Local sample removal (queued Cancel / completed Clear) never flows
    // through the items-prop sync above, so prune here too. Hidden-by-filter
    // ids that still exist survive; only truly removed ids drop, keeping
    // hiddenCheckedCount honest with no stale counts.
    checkedGenerations = pruneSelectedGenerations(checkedGenerations, rows);
    checkedRemovals = pruneCheckedRemovals(checkedRemovals, rows);
    if (selectedId === id) {
      selectedId = rows.length > 0 ? rows[0].id : null;
      selectedIncarnation = rowIncarnation(rows[0]);
    }
  }

  function actionsFor(item: QueueItem): { label: string; run: () => void }[] {
    // Sample preview keeps its local demo actions (offline/native show none
    // here — native Pause/Resume/Remove route via onControl in detail pane).
    // Live native rows are never mutated locally.
    if (mode !== "sample") return [];
    switch (item.status) {
      case "active":
        return [{ label: "Pause", run: () => setStatus(item.id, "paused") }];
      case "paused":
        return [{ label: "Resume", run: () => setStatus(item.id, "active") }];
      case "pausing":
      case "unknown":
        return [];
      case "failed":
        return [{ label: "Retry", run: () => setStatus(item.id, "queued") }];
      case "queued":
        return [{ label: "Cancel", run: () => removeRow(item.id) }];
      case "completed":
        return [{ label: "Clear", run: () => removeRow(item.id) }];
    }
  }

  const filterOptions: StatusFilter[] = ["all", ...STATUS_ORDER];
  const filterLabel: Record<StatusFilter, string> = {
    all: "All",
    active: "Active",
    queued: "Queued",
    pausing: "Pausing",
    paused: "Paused",
    failed: "Failed",
    completed: "Completed",
    unknown: "Unknown",
  };

  function countFor(f: StatusFilter): number {
    return f === "all" ? rows.length : groups[f].length;
  }
</script>

<svelte:window onkeydown={handleWindowKeydown} />

<div class="workbench">
  {#if mode === "sample"}
    <header class="topbar">
      <span class="starfield" aria-hidden="true"></span>
      <div class="brand">
        <img class="brand-logo" src={logoUrl} alt="" width="1376" height="768" decoding="async" />
        <span class="brand-divider" aria-hidden="true"></span>
        <span class="brand-text">
          <span class="wordmark">Surgui</span>
          <span class="section-name">Queue</span>
        </span>
      </div>
      <span class="conn conn-sample" role="status" aria-label="Connection: sample data preview">
        <span class="conn-dot" aria-hidden="true"></span>Sample
      </span>
    </header>
  {/if}

  {#if mode === "sample"}
    <p class="notice notice-sample" role="note">
      <strong>Sample data — browser preview only.</strong> No daemon connection, no Surge token stored or sent.
    </p>
  {:else if mode === "native"}
    <p class="notice notice-live" role="note">
      <strong>Live daemon queue.</strong> Pause and Resume are available on the selected download; conditional Remove record is available only when the daemon snapshot provides a supported immutable record identity. Daemon state can settle asynchronously after an action.
    </p>
  {:else}
    <p class="notice" role="note">
      <strong>Offline — daemon not connected.</strong> The queue starts empty. Start the bundled daemon or connect to another daemon to load downloads.
    </p>
  {/if}

  <section class="toolbar" aria-label="Queue controls">
    <div class="search-wrap">
      <label class="search-label" for="queue-search">Search downloads</label>
      <input
        id="queue-search"
        class="search"
        type="search"
        autocomplete="off"
        placeholder="Filter by file name…"
        bind:value={query}
      />
    </div>
    <div class="filters" role="group" aria-label="Filter by status">
      {#each filterOptions as f (f)}
        <button
          type="button"
          class="chip"
          aria-pressed={statusFilter === f}
          aria-label={`Show ${f} downloads, ${countFor(f)} items`}
          onclick={() => { statusFilter = f; }}
        >
          {filterLabel[f]} · {countFor(f)}
        </button>
      {/each}
    </div>
  </section>

  <section class="select-bar" aria-label="Multi-select downloads">
    <label class="select-all" for="queue-select-all">
      <input
        id="queue-select-all"
        class="select-box"
        type="checkbox"
        bind:this={selectAllEl}
        checked={allVisibleChecked}
        disabled={filtered.length === 0 || controlsBusy}
        aria-label={allVisibleChecked ? "Deselect all filtered downloads" : "Select all filtered downloads"}
        onchange={(event) => toggleSelectAll(event.currentTarget.checked)}
      />
      <span class="select-all-text">Select all</span>
    </label>
    <span class="select-count" role="status" aria-live="polite">
      {checkedCount} selected
    </span>
    <div class="select-actions" role="group" aria-label="Apply to the selected downloads">
      <button
        type="button"
        class="btn btn-select"
        disabled={mode !== "native" || controlsBusy || !selectedPauseAvailable || onPauseSelected === undefined || checkedCount === 0 || checkedCount > 100 || selectionHasUnknownGeneration}
        aria-label={`Pause ${checkedCount} visible selected downloads`}
        aria-busy={selectedPause?.running ? "true" : undefined}
        aria-describedby="selected-actions-help selected-pause-help"
        onclick={() => onPauseSelected?.(checkedVisibleTargets.map(target => ({ ...target })))}
      >
        {selectedPause?.running ? "Requesting…" : "Pause"}
      </button>
      <button
        type="button"
        class="btn btn-select"
        disabled={true}
        title="Bulk actions unavailable — backend not implemented"
        aria-label={`Stop ${checkedCount} selected downloads (unavailable — backend not implemented)`}
        aria-describedby="select-actions-unavailable"
      >
        Stop
      </button>
      <button
        type="button"
        id="queue-remove-selected"
        class="btn btn-select btn-danger"
        disabled={selectedRemoveDisabled}
        title={selectedRemoveDisabledReason ?? undefined}
        aria-label={`Remove ${checkedCount} selected downloads`}
        aria-busy={selectedRetireRunning ? "true" : undefined}
        aria-describedby="selected-actions-help selected-remove-help"
        onclick={openSelectedRemoval}
      >
        {selectedRetireRunning ? "Requesting…" : "Remove"}
      </button>
    </div>
    <p class="select-note" id="selected-actions-help">Visible selections only. Remove keeps files.</p>
    <details class="select-details">
      <summary>Action details</summary>
      <p class="select-note" id="selected-pause-help" role="note">Acknowledged means Pause was requested, not necessarily paused. Pause uses the ID, not an immutable identity. Visible selections only, up to 100 at a time; hidden selections are excluded.{mode === "native" && !selectedPauseAvailable ? " Selected Pause requires a current queue snapshot with a connection epoch." : ""} {selectionHasUnknownGeneration ? "Selected Pause requires a reliable creation time for every visible selection." : ""}</p>
      <p class="select-note" id="selected-remove-help" role="note">Remove is record-only and keeps downloaded files. Visible selections only, up to 100 at a time; hidden selections are excluded. {selectedRemoveDisabledReason ?? ""}</p>
      <p class="select-note" id="select-actions-unavailable" role="note">Selected Stop is unavailable.</p>
    </details>
    {#if pendingSelectedRemoval}
      {@const pendingRemoval = pendingSelectedRemoval}
      <div
        class="remove-confirm selected-remove-confirm"
        role="group"
        aria-label={`Confirm removal of ${pendingRemoval.targets.length} captured queue ${pendingRemoval.targets.length === 1 ? "record" : "records"}`}
        aria-describedby="selected-remove-confirm-help"
      >
        <p class="remove-explain" id="selected-remove-confirm-help">
          Remove {pendingRemoval.targets.length} selected {pendingRemoval.targets.length === 1 ? "queue record" : "queue records"}? This retires only those captured queue records; downloaded files are kept. The daemon may settle asynchronously, and nothing is retried automatically.
        </p>
        <div class="remove-confirm-actions">
          <button
            type="button"
            id="queue-selected-remove-confirm"
            class="btn btn-danger"
            disabled={controlsBusy || !pendingSelectedRemovalValid || selectedRetireUnresolved || onRetireSelected === undefined}
            aria-busy={selectedRetireRunning ? "true" : undefined}
            onclick={confirmSelectedRemoval}
          >
            {selectedRetireRunning ? "Requesting…" : `Confirm remove ${pendingRemoval.targets.length}`}
          </button>
          <button
            type="button"
            id="queue-selected-remove-cancel"
            class="btn"
            onclick={cancelSelectedRemoval}
          >
            Cancel
          </button>
        </div>
      </div>
    {/if}
    {#if selectedPause}
      <div class="select-note" role="status" aria-live="polite">
        {selectedPause.running ? "Sending requests for rows visible and selected when Pause was pressed." : selectedPause.previousConnection ? "Previous connection pause request results for rows visible and selected when Pause was pressed:" : "Pause request results for rows visible and selected when Pause was pressed:"}
        <ol class="selected-results">
          {#each selectedPause.results as result, index}
            <li>Request {index + 1} — {result.name} — {result.status === "acknowledged" ? "Pause requested" : result.status === "unconfirmed" ? "Request unconfirmed; do not retry automatically" : "Not attempted"}{#if requestOrdinals.get(result.id) !== index + 1} — Captured row is not currently visible{/if}</li>
          {/each}
        </ol>
      </div>
    {/if}
    {#if selectedRetire}
      <div class="select-note selected-retire-results">
        <div
          id="queue-selected-retire-results"
          role="status"
          aria-live="polite"
          tabindex="-1"
        >
          <p class="selected-retire-heading">
            {#if selectedRetire.running}
              Sending removal requests for {selectedRetire.results.length} captured {selectedRetire.results.length === 1 ? "record" : "records"}. Results belong to that confirmed request, not the current checkbox selection.
            {:else if selectedRetire.previousConnection}
              Previous connection selected removal results for {selectedRetire.results.length} captured {selectedRetire.results.length === 1 ? "record" : "records"}. They belong to that earlier confirmed request, not the current checkbox selection.
            {:else}
              Selected removal results for {selectedRetire.results.length} captured {selectedRetire.results.length === 1 ? "record" : "records"}. They belong to that confirmed request, not the current checkbox selection.
            {/if}
          </p>
          <ol class="selected-results" aria-label="Selected removal requests by ordinal">
            {#each selectedRetire.results as result (result.index)}
              <li>Request {result.index + 1} — {selectedRetireStatusLabel(result.status)}</li>
            {/each}
          </ol>
          {#if selectedRetire.notice}
            <p class="selected-retire-notice" role="note">{selectedRetire.notice}</p>
          {/if}
        </div>
        {#if !selectedRetire.running && onDismissSelectedRetire}
          <button
            type="button"
            class="btn"
            aria-label="Dismiss selected removal results"
            onclick={dismissSelectedRetireResults}
          >
            Dismiss
          </button>
        {/if}
      </div>
    {/if}
    {#if hiddenCheckedCount > 0}
      <p class="select-note" role="note">{hiddenCheckedCount} selected {hiddenCheckedCount === 1 ? "row is" : "rows are"} hidden by the current filter and stay selected. Select-all applies to visible rows only. Pause and selected Remove use visibility when pressed and leave hidden selections untouched.</p>
    {/if}
  </section>

  {#if mode === "native"}
    <section class="bulk-bar" aria-label="Bulk queue actions">
      <div class="bulk-actions" role="group" aria-label="Apply to the whole daemon queue">
        <button
          type="button"
          class="btn"
          disabled={controlsBusy || onBulkControl === undefined}
          aria-busy={bulkAction === "pauseAll" ? "true" : undefined}
          aria-label="Pause all downloads on the daemon"
          aria-describedby="bulk-actions-help bulk-actions-details-help"
          onclick={() => {
            if (controlsBusy || onBulkControl === undefined) return;
            onBulkControl("pauseAll");
          }}
        >
          {bulkAction === "pauseAll" ? "Pausing all…" : "Pause all"}
        </button>
        <button
          type="button"
          class="btn"
          disabled={controlsBusy || onBulkControl === undefined}
          aria-busy={bulkAction === "resumeAll" ? "true" : undefined}
          aria-label="Resume all paused downloads on the daemon"
          aria-describedby="bulk-actions-help bulk-actions-details-help"
          onclick={() => {
            if (controlsBusy || onBulkControl === undefined) return;
            onBulkControl("resumeAll");
          }}
        >
          {bulkAction === "resumeAll" ? "Resuming all…" : "Resume all"}
        </button>
      </div>
      <p class="bulk-hint" id="bulk-actions-help">Entire queue, not just filtered rows.</p>
      <details class="bulk-details bulk-action-details">
        <summary>Queue action details</summary>
        <p class="bulk-hint" id="bulk-actions-details-help">
          Pause targets everything except completed, paused, and error rows (queued and unknown included); Resume
          targets every paused row, including individually paused ones. Surge acknowledges the
          request; row changes are applied asynchronously and the queue keeps refreshing
          periodically.
        </p>
      </details>
      {#if bulkSummary}
        <p class="bulk-feedback" role="status" aria-live="polite">{bulkSummary.message}</p>
        {#if bulkSummary.status === "done" && (bulkSummary.failed ?? 0) > 0}
          <details class="bulk-details">
            <summary>Show failed items ({bulkSummary.failed})</summary>
            <ul class="bulk-failures">
              {#each bulkSummary.failures.slice(0, 20) as failure (failure.id)}
                <li>
                  <span class="bulk-failure-id">{rows.find((r) => r.id === failure.id)?.name ?? "Unknown download"}</span>
                  <span class="bulk-failure-note">{failure.error ?? "Daemon reported an error."}</span>
                </li>
              {/each}
            </ul>
            {#if bulkSummary.failures.length > 20}
              <p class="bulk-hint">Showing 20 of {bulkSummary.failures.length} failed items.</p>
            {/if}
          </details>
        {/if}
      {/if}
    </section>
  {/if}

  {#if bulkUncertainties.length > 0 || bulkUncertaintyOverflow > 0}
    <section class="bulk-uncertainty-region" aria-label="Unresolved bulk actions and record removals">
      {#each bulkUncertainties as notice (notice.id)}
        <div class="bulk-uncertain">
          <p class="bulk-uncertain-text" role="status" aria-live="polite">{notice.message}</p>
          {#if onDismissBulkUncertainty}
            <button
              type="button"
              class="btn"
              aria-label={`Dismiss ${unresolvedActionLabel(notice.action)} warning`}
              onclick={() => onDismissBulkUncertainty(notice.id)}
            >
              Dismiss
            </button>
          {/if}
        </div>
      {/each}
      {#if bulkUncertaintyOverflow > 0}
        <div class="bulk-uncertain-overflow-row">
          <p class="bulk-uncertain-overflow" role="status">
            {bulkUncertaintyOverflow} additional unresolved bulk or record-removal {bulkUncertaintyOverflow === 1 ? "action is" : "actions are"}
            not listed here. They may still apply; none were retried automatically.
          </p>
          {#if onDismissBulkUncertaintyOverflow}
            <button
              type="button"
              class="btn"
              aria-label="Dismiss overflowed action warnings"
              onclick={() => onDismissBulkUncertaintyOverflow()}
            >
              Dismiss
            </button>
          {/if}
        </div>
      {/if}
    </section>
  {/if}

  {#if hashIntentWarnings.length > 0 || hashIntentWarningOverflow > 0}
    <section class="bulk-uncertainty-region" aria-label="Unresolved hash requests">
      {#each hashIntentWarnings as warning (warning.id)}
        <div class="bulk-uncertain">
          <p class="bulk-uncertain-text" role="status" aria-live="polite">{warning.message}</p>
          {#if onDismissHashIntentWarning}
            <button
              type="button"
              class="btn"
              aria-label="Dismiss hash request warning"
              onclick={() => onDismissHashIntentWarning(warning.id)}
            >
              Dismiss
            </button>
          {/if}
        </div>
      {/each}
      {#if hashIntentWarningOverflow > 0}
        <div class="bulk-uncertain-overflow-row">
          <p class="bulk-uncertain-overflow" role="status">
            {hashIntentWarningOverflow} additional unresolved hash {hashIntentWarningOverflow === 1 ? "request is" : "requests are"}
            not listed here. Hashing may not run automatically for them; none were retried automatically.
          </p>
          {#if onDismissHashIntentWarningOverflow}
            <button
              type="button"
              class="btn"
              aria-label="Dismiss overflowed hash warnings"
              onclick={() => onDismissHashIntentWarningOverflow()}
            >
              Dismiss
            </button>
          {/if}
        </div>
      {/if}
    </section>
  {/if}

  <div class="split">
    <section class="pane list-pane" aria-label="Downloads">
      <span class="pane-ticks" aria-hidden="true"></span>
      {#if filtered.length === 0}
        <div class="empty" role="status">
          {#if rows.length === 0}
            <p class="empty-title">Queue is empty.</p>
            <p class="empty-body">
              {#if mode === "offline"}
                Nothing is tracked yet. Connect the daemon to fill this list.
              {:else if mode === "native"}
                Connected — no downloads are tracked right now.
              {:else}
                All sample rows were cleared. Reload the preview to restore them.
              {/if}
            </p>
          {:else}
            <p class="empty-title">No downloads match.</p>
            <p class="empty-body">No {statusFilter === "all" ? "" : statusFilter + " "}downloads named “{query.trim()}”. Try a shorter search.</p>
            <button
              type="button"
              class="btn"
              onclick={() => { query = ""; statusFilter = "all"; }}
            >Clear search</button>
          {/if}
        </div>
      {:else}
        <ul class="rows">
          {#each filtered as item (item.id)}
            {@const ratio = progressRatio(item)}
            {@const pct = Math.round(ratio * 100)}
            {@const requestOrdinal = requestOrdinals.get(item.id)}
            <li class="row" data-status={item.status} data-selected={selectedId === item.id} data-checked={checked.has(item.id)}>
              <input
                id={`queue-check-${item.id}`}
                type="checkbox"
                class="row-check"
                checked={checked.has(item.id)}
                disabled={controlsBusy}
                aria-label={`Select ${item.name} for bulk action`}
                onchange={(event) => toggleCheck(item.id, event.currentTarget.checked)}
              />
              <button
                type="button"
                class="row-main"
                aria-label={queueRowInspectLabel(item.name, item.status, lifecycleSuffix(item), pct, requestOrdinal)}
                aria-current={selectedId === item.id ? "true" : undefined}
                onclick={() => {
                  selectedId = item.id;
                  selectedIncarnation = rowIncarnation(item);
                  pendingRemove = null;
                }}
              >
                <span class="row-top">
                  <span class="status" data-status={item.status}>
                    <span class="status-dot" aria-hidden="true"></span>{item.status}
                  </span>
                  {#if requestOrdinal !== undefined}<span class="request-ordinal" aria-hidden="true">Request {requestOrdinal}</span>{/if}
                  <span class="row-name" title={item.name}>{item.name}</span>
                </span>
                {#if lifecycleLabel(item) !== null}
                  <span class="lifecycle" class:lifecycle-hook={item.hookFailed === true} role="note">{lifecycleLabel(item)}</span>
                {/if}
                <span
                  class="progress"
                  role="progressbar"
                  aria-label={`${item.name} progress`}
                  aria-valuemin={0}
                  aria-valuemax={100}
                  aria-valuenow={pct}
                >
                  <span class="progress-fill" data-status={item.status} style={`width: ${ratio * 100}%`}></span>
                </span>
                <span class="row-meta">
                  <span>{formatSpeed(item.speedBps)}</span>
                  <span aria-hidden="true">·</span>
                  <span>{formatEta(item)}</span>
                  <span aria-hidden="true">·</span>
                  <span>{pct}%</span>
                </span>
              </button>
              {#if mode === "sample"}
                {@const rowActions = actionsFor(item)}
                {#if rowActions.length > 0}
                  <span class="row-actions">
                    {#each rowActions as a (a.label)}
                      <button type="button" class="btn btn-row" aria-label={`${a.label} ${item.name}`} onclick={a.run}>
                        {a.label}
                      </button>
                    {/each}
                  </span>
                {/if}
              {/if}
            </li>
          {/each}
        </ul>
      {/if}
    </section>

    <section class="pane detail-pane" aria-label="Download details" aria-live="polite">
      <span class="lz-frame" aria-hidden="true">
        <svg class="lz-frame__svg" viewBox="0 0 1000 1000" preserveAspectRatio="none" focusable="false" aria-hidden="true">
          <path
            class="lz-frame__rail lz-frame__rail--outer"
            d="M 40 8 L 960 8 L 960 32 L 984 32 L 984 968 L 960 968 L 960 992 L 40 992 L 40 968 L 16 968 L 16 32 L 40 32 Z"
          />
          <path
            class="lz-frame__rail lz-frame__rail--inner"
            d="M 54 20 L 946 20 L 946 44 L 970 44 L 970 956 L 946 956 L 946 980 L 54 980 L 54 956 L 30 956 L 30 44 L 54 44 Z"
          />
        </svg>
        <span class="lz-checker-foot lz-checker-foot--l"></span>
        <span class="lz-checker-foot lz-checker-foot--r"></span>
      </span>
      {#if selected === null}
        <div class="empty">
          <p class="empty-title">Nothing selected.</p>
          <p class="empty-body">Select a download to inspect progress, speed and remaining time.</p>
        </div>
      {:else}
        {@const sel = selected}
        {@const ratio = progressRatio(sel)}
        {@const pct = Math.round(ratio * 100)}
        <h2 class="detail-name" title={sel.name}>{sel.name}</h2>
        <p class="detail-status">
          <span class="status" data-status={sel.status}>
            <span class="status-dot" aria-hidden="true"></span>{sel.status}
          </span>
        </p>
        {#if sel.processing === true}
          <p class="lifecycle-note" role="status">Processing… Post-download step is running. Not done yet.</p>
        {:else if sel.hookFailed === true}
          <p class="lifecycle-note lifecycle-failed" role="alert">Post-download step failed. Download bytes are complete; the transfer itself did not fail.</p>
        {:else if sel.status === "active" && sel.phase === "verifying"}
          <p class="lifecycle-note" role="status">Verifying… Verification is still running. Not done yet.</p>
        {:else if (sel.status === "active" || sel.status === "completed") && sel.phase === "finalizing"}
          <p class="lifecycle-note" role="status">Finalizing… Finalization is still running. Not done yet.</p>
        {/if}
        <span
          class="progress progress-large"
          role="progressbar"
          aria-label={`${sel.name} progress`}
          aria-valuemin={0}
          aria-valuemax={100}
          aria-valuenow={pct}
        >
          <span class="progress-fill" data-status={sel.status} style={`width: ${ratio * 100}%`}></span>
        </span>
        <dl class="facts">
          <div><dt>Progress</dt><dd>{pct}%</dd></div>
          <div><dt>Speed</dt><dd>{formatSpeed(sel.speedBps)}</dd></div>
          <div><dt>Remaining</dt><dd>{formatEta(sel)}</dd></div>
          <div><dt>Size</dt><dd>{formatSizePair(sel)}</dd></div>
          {#if sel.error}
            <div class="fact-error"><dt>Error</dt><dd>{sel.error}</dd></div>
          {/if}
        </dl>
        {@const hashRow = mode === "native" ? findDownloadHash(hashes, sel.id) : null}
        {#if mode === "native"}
          <section class="hash-section" aria-label="Automatic hashes for {sel.name}">
            {#if !isManaged}
              <p class="control-pending" role="note">Hashing needs the bundled daemon connection.</p>
            {:else if hashError}
              <p class="control-pending" role="alert">{hashError}</p>
              {#if onRefreshHashes}
                <div class="detail-actions">
                  <button type="button" class="btn" onclick={() => onRefreshHashes?.()} disabled={hashesLoading}>
                    {hashesLoading ? "Refreshing…" : "Refresh hashes"}
                  </button>
                </div>
              {/if}
            {:else if hashRow === null}
              <p class="control-pending" role="note">No hash requested for this download.</p>
              {#if onRefreshHashes}
                <div class="detail-actions">
                  <button type="button" class="btn" onclick={() => onRefreshHashes?.()} disabled={hashesLoading}>
                    {hashesLoading ? "Refreshing…" : "Refresh hashes"}
                  </button>
                </div>
              {/if}
            {:else if hashRow.state === "complete" && isHashComplete(hashRow)}
              <p class="control-pending" role="status">Hashes complete.</p>
              <dl class="facts hash-facts">
                <div class="hash-row">
                  <dt>MD5</dt>
                  <dd class="hash-value">{hashCopyValue(hashRow, "md5")}</dd>
                </div>
                <div class="hash-actions">
                  <button
                    type="button"
                    class="btn"
                    aria-label={`Copy MD5 for ${sel.name}`}
                    onclick={() => copyDigest(hashCopyValue(hashRow, "md5"), "md5")}
                  >
                    {copiedKind === "md5" ? "Copied" : "Copy MD5"}
                  </button>
                </div>
                <div class="hash-row">
                  <dt>SHA-256</dt>
                  <dd class="hash-value">{hashCopyValue(hashRow, "sha256")}</dd>
                </div>
                <div class="hash-actions">
                  <button
                    type="button"
                    class="btn"
                    aria-label={`Copy SHA-256 for ${sel.name}`}
                    onclick={() => copyDigest(hashCopyValue(hashRow, "sha256"), "sha256")}
                  >
                    {copiedKind === "sha256" ? "Copied" : "Copy SHA-256"}
                  </button>
                </div>
              </dl>
              {#if copyError}
                <p class="control-pending" role="alert">{copyError}</p>
              {/if}
            {:else}
              <p class="control-pending" role="status">{hashDisplayForRow(hashRow, sel.status, true) ?? "Hash state unknown."}</p>
              {#if onRefreshHashes}
                <div class="detail-actions">
                  <button type="button" class="btn" onclick={() => onRefreshHashes?.()} disabled={hashesLoading}>
                    {hashesLoading ? "Refreshing…" : "Refresh hashes"}
                  </button>
                </div>
              {/if}
            {/if}
          </section>
        {/if}
        <div class="detail-actions">
          {#if mode === "sample"}
            {#each actionsFor(sel) as a (a.label)}
              <button type="button" class="btn" aria-label={`${a.label} ${sel.name}`} onclick={a.run}>
                {a.label}
              </button>
            {/each}
          {:else if mode === "native"}
            {@const nativePrimary = sel.status === "active" ? "pause" : sel.status === "paused" ? "resume" : null}
            {@const isBusy = controlsBusy}
            {@const isSelfBusy = controllingId === sel.id}
            {@const isOpening = openingId !== null && openingId !== undefined}
            {@const isSelfOpening = openingId === sel.id}
            {@const locationBlocked = !isManaged || isBusy || isOpening}
            {@const selectedToken = rowIncarnation(sel)}
            {@const removeAvailable = selectedRemoveAvailable && selectedToken !== null && typeof connectionKey === "number" && onRetireRecord !== undefined}
            {#if nativePrimary !== null}
              <button
                type="button"
                class="btn"
                disabled={isBusy}
                aria-busy={isSelfBusy ? "true" : undefined}
                aria-label={`${nativePrimary === "pause" ? "Pause" : "Resume"} ${sel.name}`}
                onclick={() => {
                  if (isBusy || onControl === undefined) return;
                  pendingRemove = null;
                  onControl(nativePrimary, sel.id);
                }}
              >
                {isSelfBusy ? (nativePrimary === "pause" ? "Pausing…" : "Resuming…") : nativePrimary === "pause" ? "Pause" : "Resume"}
              </button>
            {/if}
            {#if sel.status === "completed"}
              <button
                type="button"
                class="btn"
                disabled={locationBlocked}
                aria-busy={isSelfOpening ? "true" : undefined}
                aria-label={`Open download location for ${sel.name}`}
                onclick={() => {
                  if (locationBlocked || onOpenLocation === undefined) return;
                  onOpenLocation(sel.id);
                }}
              >
                {isSelfOpening ? "Opening…" : "Open download location"}
              </button>
              {#if !isManaged}
                <p class="control-pending" role="note">Open location needs the bundled daemon connection.</p>
              {:else if isOpening && !isSelfOpening}
                <p class="control-pending" role="status">Opening another download… try again shortly.</p>
              {/if}
              {#if locationError && (locationErrorId == null || locationErrorId === sel.id)}
                <p class="control-pending" role="alert">{locationError}</p>
              {/if}
            {/if}
            {#if pendingRemove !== null && pendingRemove.id === sel.id && pendingRemove.connectionKey === connectionKey && selectedToken !== null && pendingRemove.incarnation === selectedToken}
              <div class="remove-confirm" role="group" aria-label={`Confirm removal of ${sel.name}`}>
                <p class="remove-explain">Removing retires only the queue record metadata for the captured row identity. Completed final files, partial working files, and backups remain. Partial bytes may change.</p>
                <div class="remove-confirm-actions">
                  <button
                    type="button"
                    id={`native-remove-${sel.id}-confirm`}
                    class="btn btn-danger"
                    disabled={isBusy || !removeAvailable}
                    aria-busy={isSelfBusy ? "true" : undefined}
                    onclick={() => {
                      const target = pendingRemove;
                      if (isBusy || onRetireRecord === undefined || target === null || !removeAvailable || selectedToken === null || target.id !== sel.id || target.incarnation !== selectedToken || target.connectionKey !== connectionKey) return;
                      pendingRemove = null;
                      onRetireRecord({ ...target });
                    }}
                  >
                    {isSelfBusy ? "Removing…" : "Confirm remove"}
                  </button>
                  <button
                    type="button"
                    class="btn"
                    disabled={isBusy}
                    onclick={() => {
                      pendingRemove = null;
                      queueMicrotask(() => document.getElementById(`native-remove-${sel.id}`)?.focus());
                    }}
                  >
                    Cancel
                  </button>
                </div>
              </div>
            {:else}
              <button
                type="button"
                id={`native-remove-${sel.id}`}
                class="btn"
                disabled={isBusy || !removeAvailable}
                aria-expanded="false"
                aria-label={removeAvailable ? `Remove ${sel.name} from queue` : `Remove ${sel.name} from queue (unavailable — no matching supported record identity)`}
                onclick={() => {
                  if (isBusy || !removeAvailable || selectedToken === null) return;
                  pendingRemove = { id: sel.id, incarnation: selectedToken, connectionKey: connectionKey ?? null };
                  queueMicrotask(() => document.getElementById(`native-remove-${sel.id}-confirm`)?.focus());
                }}
              >
                Remove from queue
              </button>
              {#if !removeAvailable}
                <p class="control-pending" role="note">Record removal is unavailable for this selection. The current daemon snapshot did not include a matching supported immutable record identity; nothing was removed.</p>
              {/if}
            {/if}
            {#if isBusy}
              <p class="control-pending" role="status">Sending to daemon… state settles asynchronously.</p>
            {/if}
          {/if}
        </div>
      {/if}
    </section>
  </div>

  <footer class="statusbar" aria-live="polite">
    <span>{rows.length} tracked</span>
    <span aria-hidden="true">·</span>
    <span>{groups.active.length} active</span>
    <span aria-hidden="true">·</span>
    <span>{formatSpeed(activeSpeed)} overall</span>
    {#if checkedCount > 0}
      <span aria-hidden="true">·</span>
      <span>{checkedCount} selected</span>
    {/if}
  </footer>
</div>

<style>
  /* Queue screen: near-black field with stepped twin rails, checker feet,
   * Times serif copy and mono telemetry. Visual reference: Lunarz.
   * Type: Times New Roman serif (headings/copy) + system mono (telemetry only). Dark-only.
   * One twin-framed region (detail pane); list pane carries corner-bracket ticks only, per
   *   design.md Stepped twin frame (at most one twin-framed region visible at a time).
   * Logo: full source mark, aria-decorative; screen blend drops its black field onto paper.
   * Contrast: focus ring uses --color-focus at high lightness against every
   *   surface; status labels read as text plus a dot glyph, never colour alone.
   * Motion-cut: no transitions — state changes and progress percentage updates apply
   *   instantly (progress widths snap, no width animation). Reduced motion honoured:
   *   durations clamped to 150ms and the :active nudge is disabled under the media query.
   */
  .workbench {
    /* Local aliases — every value traces to a tokens.css token (no inline colour). */
    --lz-line: var(--color-ink-2);
    --lz-line-dim: var(--color-rule-2);
    --lz-panel: var(--color-paper);
    --lz-panel-2: var(--color-paper-2);
    --lz-checker: color-mix(in oklab, var(--color-ink) 82%, transparent);
    --lz-checker-soft: color-mix(in oklab, var(--color-ink) 44%, transparent);
    color-scheme: dark;
    display: flex;
    flex-direction: column;
    gap: var(--space-sm);
    max-width: 72rem;
    margin-inline: auto;
    padding: var(--space-md);
    min-width: 0;
  }

  /* ---- Brand header ---- */
  .topbar {
    position: relative;
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: var(--space-xs) var(--space-md);
    border-bottom: 1px solid var(--color-rule);
    padding-bottom: var(--space-sm);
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
      radial-gradient(circle at 13% 62%, var(--lz-checker) 0 1px, transparent 1.4px),
      radial-gradient(circle at 71% 28%, var(--lz-checker-soft) 0 1px, transparent 1.4px),
      radial-gradient(circle at 88% 70%, var(--lz-checker-soft) 0 1px, transparent 1.4px),
      radial-gradient(circle at 52% 18%, var(--lz-checker-soft) 0 1px, transparent 1.4px);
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
    /* Full source mark on near-black paper: screen blend lifts the mark and
       dissolves the image's own black field. No recolour, glow, or redraw. */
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
    font-family: var(--font-ui);
    font-weight: 700;
    font-size: var(--text-md);
    font-style: normal;
    letter-spacing: -0.01em;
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

  .conn {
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

  .conn-dot {
    width: 0.5rem;
    height: 0.5rem;
    background: var(--color-neutral);
    border-radius: 1px;
    flex: none;
  }

  .conn-sample .conn-dot {
    background: var(--color-accent);
  }

  /* ---- Notices ---- */
  .notice {
    margin: 0;
    font-size: var(--text-sm);
    line-height: 1.5;
    color: var(--color-muted);
    border: 1px solid var(--color-rule);
    border-radius: 0;
    background: var(--color-paper-2);
    padding: var(--space-sm) var(--space-md);
    overflow-wrap: anywhere;
    min-width: 0;
  }

  .notice strong {
    color: var(--color-ink);
  }

  .notice-sample {
    border-color: var(--color-rule-2);
    background: var(--color-paper-2);
    color: var(--color-ink);
  }

  .notice-live {
    border-color: var(--color-rule-2);
    background: var(--color-paper);
    color: var(--color-ink);
  }

  /* ---- Toolbar ---- */
  .toolbar {
    display: flex;
    flex-direction: column;
    gap: var(--space-sm);
    min-width: 0;
  }

  .search-wrap {
    display: flex;
    flex-direction: column;
    gap: var(--space-2xs);
    min-width: 0;
  }

  .search-label {
    font-family: var(--font-mono);
    font-size: var(--text-xs);
    text-transform: uppercase;
    letter-spacing: 0.1em;
    color: var(--color-neutral);
  }

  .search {
    box-sizing: border-box;
    min-height: var(--control-h);
    font-family: var(--font-ui);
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

  .search::placeholder {
    color: var(--color-neutral);
  }

  @media (hover: hover) {
    .search:hover {
      background: var(--color-paper-2);
    }
  }

  .filters {
    display: flex;
    flex-wrap: wrap;
    gap: var(--space-xs);
    min-width: 0;
  }

  .chip {
    min-height: var(--control-h);
    font-family: var(--font-mono);
    font-size: var(--text-xs);
    font-variant-numeric: tabular-nums;
    letter-spacing: 0.04em;
    color: var(--color-muted);
    background: transparent;
    border: 1px solid var(--color-rule-2);
    border-radius: 0;
    padding: 0 var(--space-sm);
    white-space: nowrap;
    cursor: pointer;
  }

  .chip[aria-pressed="true"] {
    color: var(--color-accent-ink);
    background: var(--color-ink);
    border-color: var(--color-ink);
  }

  /* ---- Multi-select bar ---- */
  .select-bar {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: var(--space-xs) var(--space-sm);
    border: 1px solid var(--color-rule);
    background: var(--color-paper-2);
    padding: var(--space-xs) var(--space-sm);
    min-width: 0;
  }
  .select-all {
    display: inline-flex;
    align-items: center;
    gap: var(--space-2xs);
    min-height: var(--control-h);
    cursor: pointer;
    min-width: 0;
  }
  .select-all:has(.select-box:disabled) {
    cursor: not-allowed;
  }
  .select-box {
    width: 1.125rem;
    height: 1.125rem;
    flex: none;
    accent-color: var(--color-accent);
    cursor: pointer;
  }
  .select-box:disabled {
    cursor: not-allowed;
    opacity: 0.55;
  }
  .select-all-text {
    font-family: var(--font-mono);
    font-size: var(--text-xs);
    text-transform: uppercase;
    letter-spacing: 0.08em;
    color: var(--color-ink);
    white-space: nowrap;
  }
  .select-count {
    font-family: var(--font-mono);
    font-size: var(--text-xs);
    font-variant-numeric: tabular-nums;
    letter-spacing: 0.04em;
    color: var(--color-muted);
    white-space: nowrap;
  }
  .select-actions {
    display: flex;
    flex-wrap: wrap;
    gap: var(--space-2xs);
    margin-left: auto;
    min-width: 0;
  }
  .btn-select {
    min-height: 2.25rem;
  }
  .select-note {
    flex: 1 1 100%;
    margin: 0;
    font-family: var(--font-mono);
    font-size: var(--text-xs);
    color: var(--color-neutral);
    overflow-wrap: anywhere;
    min-width: 0;
  }
  .select-details {
    flex: 1 1 100%;
    min-width: 0;
    font-family: var(--font-mono);
    font-size: var(--text-xs);
    color: var(--color-neutral);
  }
  .select-details summary {
    cursor: pointer;
    color: var(--color-ink);
    min-height: var(--control-h);
    display: flex;
    align-items: center;
  }
  /* display:flex on summary suppresses the native disclosure marker, so
     these two new disclosures draw their own triangle. Scoped to the new
     bulk help details only; the existing bulk failure details are unchanged.
     Native <details>/<summary> keyboard and focus behavior is untouched. */
  .select-details summary::before,
  .bulk-action-details summary::before {
    content: "";
    flex: 0 0 auto;
    width: 0;
    height: 0;
    margin-inline-end: var(--space-2xs);
    border-top: 0.3rem solid transparent;
    border-bottom: 0.3rem solid transparent;
    border-left: 0.45rem solid currentColor;
    border-right: 0 solid transparent;
  }
  .select-details[open] summary::before,
  .bulk-action-details[open] summary::before {
    border-top: 0.45rem solid currentColor;
    border-bottom: 0 solid transparent;
    border-left: 0.3rem solid transparent;
    border-right: 0.3rem solid transparent;
  }
  .select-details .select-note {
    margin-top: var(--space-2xs);
  }

  .selected-results {
    list-style: none;
    padding: 0;
    margin: var(--space-xs) 0 0;
  }

  .selected-retire-results {
    display: flex;
    flex-wrap: wrap;
    align-items: flex-start;
    gap: var(--space-xs);
    min-width: 0;
  }

  .selected-retire-results > [role="status"] {
    flex: 1 1 100%;
    min-width: 0;
  }

  .selected-retire-heading,
  .selected-retire-notice {
    margin: 0;
    overflow-wrap: anywhere;
    min-width: 0;
  }

  .selected-retire-notice {
    margin-top: var(--space-2xs);
    color: var(--color-ink);
  }

  /* ---- Bulk actions (daemon-wide, not filtered) ---- */
  .bulk-bar {
    display: flex;
    flex-direction: column;
    gap: var(--space-xs);
    border: 1px solid var(--color-rule);
    background: var(--color-paper-2);
    padding: var(--space-sm) var(--space-md);
    min-width: 0;
  }

  .bulk-actions {
    display: flex;
    flex-wrap: wrap;
    gap: var(--space-xs);
    min-width: 0;
  }

  .bulk-hint {
    margin: 0;
    font-size: var(--text-sm);
    line-height: 1.5;
    color: var(--color-muted);
    overflow-wrap: anywhere;
    min-width: 0;
  }

  .bulk-uncertainty-region {
    display: flex;
    flex-direction: column;
    gap: var(--space-xs);
    padding: var(--space-sm) var(--space-md);
    min-width: 0;
  }

  .bulk-uncertain-overflow {
    margin: 0;
    font-size: var(--text-sm);
    line-height: 1.5;
    color: var(--color-muted);
    overflow-wrap: anywhere;
    min-width: 0;
  }

  .bulk-uncertain-overflow-row {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: var(--space-xs);
    min-width: 0;
  }

  .bulk-uncertain {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: var(--space-xs);
    border: 1px solid var(--color-error);
    background: var(--color-error-wash);
    padding: var(--space-xs) var(--space-sm);
    min-width: 0;
  }

  .bulk-uncertain-text {
    flex: 1 1 18rem;
    margin: 0;
    font-size: var(--text-sm);
    line-height: 1.5;
    color: var(--color-ink);
    overflow-wrap: anywhere;
    min-width: 0;
  }

  .bulk-feedback {
    margin: 0;
    font-size: var(--text-sm);
    line-height: 1.5;
    color: var(--color-ink);
    overflow-wrap: anywhere;
    min-width: 0;
  }

  .bulk-details {
    min-width: 0;
    font-size: var(--text-sm);
    color: var(--color-muted);
  }

  .bulk-details summary {
    cursor: pointer;
    color: var(--color-ink);
    min-height: var(--control-h);
    display: flex;
    align-items: center;
  }

  .bulk-failures {
    list-style: none;
    margin: var(--space-xs) 0 0;
    padding: 0;
    border-top: 1px solid var(--color-rule);
    min-width: 0;
  }

  .bulk-failures li {
    display: flex;
    flex-direction: column;
    gap: var(--space-2xs);
    padding-block: var(--space-xs);
    border-bottom: 1px solid var(--color-rule);
    min-width: 0;
  }

  .bulk-failure-id {
    font-family: var(--font-mono);
    font-size: var(--text-xs);
    color: var(--color-ink);
    overflow-wrap: anywhere;
    min-width: 0;
  }

  .bulk-failure-note {
    font-size: var(--text-sm);
    color: var(--color-muted);
    overflow-wrap: anywhere;
    min-width: 0;
  }

  /* ---- Split ---- */
  .split {
    display: grid;
    grid-template-columns: minmax(0, 1fr);
    gap: var(--space-md);
    align-items: start;
    min-width: 0;
  }

  .pane {
    position: relative;
    background: var(--color-paper);
    border-radius: 0;
    min-width: 0;
  }

  .list-pane {
    padding: var(--space-sm);
    border: 1px solid var(--color-rule);
  }

  /* Corner-bracket ticks — echo the stepped-rail family without a second twin frame. */
  .pane-ticks {
    position: absolute;
    inset: 5px;
    pointer-events: none;
    z-index: 0;
  }

  .pane-ticks::before,
  .pane-ticks::after {
    content: "";
    position: absolute;
    width: 15px;
    height: 15px;
  }

  .pane-ticks::before {
    top: 0;
    right: 0;
    border-top: 1px solid var(--lz-line-dim);
    border-right: 1px solid var(--lz-line-dim);
  }

  .pane-ticks::after {
    bottom: 0;
    left: 0;
    border-bottom: 1px solid var(--lz-line-dim);
    border-left: 1px solid var(--lz-line-dim);
  }

  .detail-pane {
    padding: var(--space-md) var(--space-xl);
    border: none;
    overflow: visible;
  }

  .detail-pane > *:not(.lz-frame) {
    position: relative;
    z-index: 1;
  }

  /* Stepped twin-rail decorative frame (the one framed region). */
  .lz-frame {
    position: absolute;
    inset: 0;
    pointer-events: none;
    z-index: 0;
    overflow: visible;
  }

  .lz-frame__svg {
    position: absolute;
    inset: 0;
    width: 100%;
    height: 100%;
    display: block;
    fill: none;
    overflow: visible;
  }

  .lz-frame__rail {
    fill: none;
    vector-effect: non-scaling-stroke;
    stroke-linejoin: miter;
    stroke-linecap: butt;
  }

  .lz-frame__rail--outer {
    stroke: var(--lz-line);
    stroke-width: 1;
  }

  .lz-frame__rail--inner {
    stroke: var(--lz-line-dim);
    stroke-width: 1;
  }

  /* Checker foot detail: two bands capping the framed region's base. */
  .lz-checker-foot {
    position: absolute;
    bottom: 2px;
    width: 30%;
    max-width: 200px;
    height: 9px;
    pointer-events: none;
    z-index: 0;
    background-color: var(--color-rule-2);
    background-image:
      linear-gradient(
        to bottom,
        color-mix(in oklab, var(--color-ink) 32%, transparent),
        transparent 42%,
        color-mix(in oklab, var(--color-paper) 62%, transparent)
      ),
      repeating-conic-gradient(var(--lz-checker) 0% 25%, transparent 0% 50%),
      repeating-conic-gradient(var(--lz-checker-soft) 0% 25%, transparent 0% 50%);
    background-size: 100% 100%, 7px 7px, 3px 3px;
    background-repeat: no-repeat, repeat, repeat;
    background-position: 0 0, 0 0, 1px 1px;
    opacity: 0.85;
  }

  .lz-checker-foot--l {
    left: 16%;
  }

  .lz-checker-foot--r {
    right: 16%;
  }

  /* ---- Rows (compact approved density: noticeably shorter, same tokens) ---- */
  .rows {
    list-style: none;
    margin: 0;
    padding: 0;
    display: flex;
    flex-direction: column;
    gap: 2px;
  }

  .row {
    display: flex;
    flex-direction: row;
    align-items: flex-start;
    gap: var(--space-xs);
    border: 1px solid transparent;
    border-radius: 0;
    padding: var(--space-2xs) var(--space-sm);
    min-width: 0;
    max-width: 100%;
    /* Keep focus outlines visible: the outer row must not clip (overflow
     * hidden here clips checkbox/row-main :focus-visible rings). Single-line
     * ellipsis is still enforced by the inner .row-main/.row-top/.row-name
     * chain, which keeps overflow hidden + min-width 0. */
    overflow: visible;
  }

  .row[data-selected="true"] {
    border-color: var(--color-accent);
    background: var(--color-accent-wash);
  }

  /* Bulk-checked rows stay visually distinct from detail-selected rows:
     checked = dashed rule + checkbox state; selected = accent wash. */
  .row[data-checked="true"] {
    border-color: var(--color-rule-2);
    border-style: dashed;
  }
  .row[data-selected="true"][data-checked="true"] {
    border-style: solid;
    border-color: var(--color-accent);
  }

  .row-check {
    width: 1.125rem;
    height: 1.125rem;
    flex: none;
    margin-top: 0.2rem;
    accent-color: var(--color-accent);
    cursor: pointer;
  }

  .row-main {
    display: flex;
    flex: 1 1 auto;
    flex-direction: column;
    gap: 2px;
    background: none;
    border: 0;
    padding: 0;
    text-align: start;
    font: inherit;
    color: var(--color-ink);
    cursor: pointer;
    min-width: 0;
    max-width: 100%;
    overflow: hidden;
  }

  .row-top {
    display: flex;
    align-items: baseline;
    gap: var(--space-sm);
    min-width: 0;
    max-width: 100%;
    overflow: hidden;
  }

  .request-ordinal {
    flex: none;
    font-family: var(--font-mono);
    font-size: var(--text-xs);
    color: var(--color-muted);
    border: 1px solid var(--color-rule-2);
    padding: 0 var(--space-2xs);
    white-space: nowrap;
  }

  .row-name {
    flex: 1 1 auto;
    font-family: var(--font-ui);
    font-weight: 600;
    font-size: var(--text-base);
    letter-spacing: -0.005em;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
    min-width: 0;
    max-width: 100%;
  }

  .status {
    display: inline-flex;
    align-items: center;
    gap: var(--space-2xs);
    font-family: var(--font-mono);
    font-size: var(--text-xs);
    text-transform: uppercase;
    letter-spacing: 0.08em;
    color: var(--color-neutral);
    white-space: nowrap;
    flex: none;
  }

  /* Shape carries the class, the text label carries the truth — never colour alone. */
  .status-dot {
    width: 0.5rem;
    height: 0.5rem;
    background: var(--color-rule-2);
    border-radius: 50%;
    flex: none;
  }

  .status[data-status="active"] {
    color: var(--color-accent);
  }
  .status[data-status="active"] .status-dot {
    background: var(--color-accent);
  }

  .status[data-status="failed"] {
    color: var(--color-error);
  }
  .status[data-status="failed"] .status-dot {
    background: var(--color-error);
    border-radius: 1px;
    transform: rotate(45deg);
  }

  /* Pausing is transitional: accent-tinted but text stays "pausing" — never "paused". */
  .status[data-status="pausing"] {
    color: var(--color-accent);
  }
  .status[data-status="pausing"] .status-dot {
    background: transparent;
    border: 1px solid var(--color-accent);
  }

  /* Paused gets a squared marker so it reads distinct from active/queued at a glance. */
  .status[data-status="paused"] .status-dot {
    border-radius: 1px;
  }

  /* Unknown keeps neutral ink with a hollow marker so it reads as unclassified. */
  .status[data-status="unknown"] {
    color: var(--color-neutral);
  }
  .status[data-status="unknown"] .status-dot {
    background: transparent;
    border: 1px solid var(--color-rule-2);
  }

  .status[data-status="completed"] {
    color: var(--color-ok);
  }
  .status[data-status="completed"] .status-dot {
    background: var(--color-ok);
  }

  /* Lifecycle line: text carries the truth, colour only reinforces it. */
  .lifecycle {
    font-family: var(--font-mono);
    font-size: var(--text-xs);
    letter-spacing: 0.08em;
    text-transform: uppercase;
    color: var(--color-accent);
    white-space: nowrap;
    overflow-wrap: anywhere;
  }

  .lifecycle-hook {
    color: var(--color-error);
  }

  .lifecycle-note {
    margin: var(--space-xs) 0 0;
    font-size: var(--text-sm);
    line-height: 1.5;
    color: var(--color-ink);
    border: 1px solid var(--color-rule-2);
    background: var(--color-paper-2);
    padding: var(--space-xs) var(--space-sm);
    overflow-wrap: anywhere;
    min-width: 0;
  }

  .lifecycle-failed {
    border-color: var(--color-error);
    background: var(--color-error-wash);
  }

  .progress {
    display: block;
    height: 0.25rem;
    border-radius: 0;
    background-color: var(--color-paper-3);
    background-image: repeating-linear-gradient(
      to right,
      transparent 0 6px,
      color-mix(in oklab, var(--color-ink) 7%, transparent) 6px 7px
    );
    overflow: hidden;
  }

  .progress-large {
    height: 0.625rem;
    margin-top: var(--space-sm);
  }

  .progress-fill {
    display: block;
    height: 100%;
    background: var(--color-neutral);
  }

  .progress-fill[data-status="active"] {
    background: var(--color-accent);
  }
  .progress-fill[data-status="failed"] {
    background: var(--color-error);
  }
  .progress-fill[data-status="completed"] {
    background: var(--color-ok);
  }

  .row-meta {
    display: flex;
    flex-wrap: wrap;
    gap: var(--space-2xs) var(--space-xs);
    font-family: var(--font-mono);
    font-size: var(--text-xs);
    line-height: 1.35;
    font-variant-numeric: tabular-nums;
    color: var(--color-neutral);
  }

  .row-actions {
    display: flex;
    flex: 0 0 auto;
    flex-wrap: wrap;
    gap: var(--space-xs);
    padding-inline: var(--space-2xs);
    min-width: 0;
    max-width: 100%;
  }

  /* ---- Buttons ---- */
  .btn {
    min-height: var(--control-h);
    display: inline-flex;
    align-items: center;
    justify-content: center;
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

  .btn-row {
    min-height: var(--control-h);
  }

  @media (hover: hover) {
    .btn:hover:not(:disabled),
    .chip:hover {
      border-color: var(--color-ink-2);
    }
    .chip[aria-pressed="true"]:hover {
      border-color: var(--color-ink);
    }
  }

  .btn:active:not(:disabled),
  .chip:active {
    transform: translateY(1px);
  }

  :focus {
    outline: none;
  }
  :focus-visible {
    outline: 2px solid var(--color-focus);
    outline-offset: 2px;
  }

  /* ---- Empty ---- */
  .empty {
    padding: var(--space-lg) var(--space-md);
    text-align: start;
    min-width: 0;
  }

  .empty-title {
    margin: 0 0 var(--space-2xs);
    font-family: var(--font-ui);
    font-weight: 700;
    font-style: normal;
    color: var(--color-ink);
  }

  .empty-body {
    margin: 0 0 var(--space-md);
    font-size: var(--text-sm);
    line-height: 1.55;
    color: var(--color-muted);
    overflow-wrap: anywhere;
  }

  /* ---- Detail ---- */
  .detail-name {
    margin: 0;
    font-family: var(--font-ui);
    font-weight: 700;
    font-style: normal;
    font-size: var(--text-md);
    letter-spacing: -0.01em;
    overflow-wrap: anywhere;
    min-width: 0;
  }

  .detail-status {
    margin: var(--space-xs) 0 0;
  }

  .facts {
    margin: var(--space-md) 0 0;
    display: grid;
    gap: 0;
    min-width: 0;
  }

  .facts > div {
    display: grid;
    grid-template-columns: minmax(5rem, 6.5rem) minmax(0, 1fr);
    gap: var(--space-sm);
    border-top: 1px solid var(--color-rule);
    padding: var(--space-xs) 0;
    font-size: var(--text-sm);
    min-width: 0;
  }

  .facts dt {
    font-family: var(--font-mono);
    font-size: var(--text-xs);
    text-transform: uppercase;
    letter-spacing: 0.08em;
    color: var(--color-neutral);
    margin: 0;
  }

  .facts dd {
    margin: 0;
    color: var(--color-ink);
    font-family: var(--font-mono);
    font-variant-numeric: tabular-nums;
    overflow-wrap: anywhere;
    min-width: 0;
  }

  .hash-section {
    margin-top: var(--space-md);
    border-top: 1px solid var(--color-rule);
    padding-top: var(--space-sm);
    min-width: 0;
  }

  .hash-facts {
    margin-top: var(--space-sm);
  }

  .hash-row dd.hash-value {
    user-select: text;
    overflow-wrap: anywhere;
    word-break: break-all;
    min-width: 0;
  }

  .hash-actions {
    border-top: none !important;
    padding-top: 0 !important;
  }

  .hash-actions .btn {
    min-width: max-content;
  }

  .fact-error dt,
  .fact-error dd {
    color: var(--color-error);
  }

  .fact-error dt::before {
    content: "";
    display: inline-block;
    width: 0.45rem;
    height: 0.45rem;
    margin-right: var(--space-2xs);
    background: var(--color-error);
    transform: rotate(45deg) translateY(-1px);
    vertical-align: middle;
  }

  .detail-actions {
    display: flex;
    flex-wrap: wrap;
    gap: var(--space-xs);
    margin-top: var(--space-md);
    min-width: 0;
  }

  .btn:disabled {
    opacity: 0.55;
    cursor: not-allowed;
  }

  .btn[aria-busy="true"] {
    cursor: progress;
  }

  .btn-danger {
    border-color: var(--color-error);
    color: var(--color-error);
    background: var(--color-error-wash);
  }

  .remove-confirm {
    flex: 1 1 100%;
    min-width: 0;
    border: 1px solid var(--color-rule-2);
    border-radius: 0;
    background: var(--color-paper-2);
    padding: var(--space-sm) var(--space-md);
  }

  .remove-explain {
    margin: 0 0 var(--space-sm);
    font-size: var(--text-sm);
    line-height: 1.5;
    color: var(--color-ink);
    overflow-wrap: anywhere;
    min-width: 0;
  }

  .remove-confirm-actions {
    display: flex;
    flex-wrap: wrap;
    gap: var(--space-xs);
    min-width: 0;
  }

  .control-pending {
    flex: 1 1 100%;
    margin: var(--space-2xs) 0 0;
    font-family: var(--font-mono);
    font-size: var(--text-xs);
    letter-spacing: 0.04em;
    color: var(--color-neutral);
    overflow-wrap: anywhere;
    min-width: 0;
  }

  /* ---- Status bar (dense mono telemetry) ---- */
  .statusbar {
    display: flex;
    flex-wrap: wrap;
    gap: var(--space-xs);
    font-family: var(--font-mono);
    font-size: var(--text-xs);
    font-variant-numeric: tabular-nums;
    letter-spacing: 0.04em;
    color: var(--color-neutral);
    border-top: 1px solid var(--color-rule);
    padding-top: var(--space-sm);
  }

  /* ---- Responsive ---- */
  @media (min-width: 40rem) {
    .toolbar {
      flex-direction: row;
      align-items: end;
      justify-content: space-between;
    }
    .search-wrap {
      flex: 0 1 22rem;
    }
    .brand-divider {
      min-height: 2rem;
    }
    .bulk-bar {
      flex-direction: row;
      flex-wrap: wrap;
      align-items: center;
    }
    .bulk-hint,
    .bulk-feedback,
    .bulk-details,
    .bulk-uncertain {
      flex: 1 1 100%;
    }
  }

  @media (min-width: 60rem) {
    .split {
      grid-template-columns: minmax(0, 25rem) minmax(0, 1fr);
    }
  }

  @media (max-width: 30rem) {
    .brand-logo {
      height: 2.75rem;
    }
    .detail-pane {
      padding-inline: var(--space-lg);
    }
    .facts > div {
      grid-template-columns: minmax(4.5rem, 5.5rem) minmax(0, 1fr);
    }
  }

  @media (prefers-reduced-motion: reduce) {
    *,
    *::before,
    *::after {
      animation-duration: 150ms !important;
      transition-duration: 150ms !important;
    }
    .btn:active:not(:disabled),
    .chip:active {
      transform: none;
    }
  }
</style>
