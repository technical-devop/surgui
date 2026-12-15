<script lang="ts">
  /**
   * BackupSettingsProof — preview-only visual proof of the delete/backups
   * settings block. Replacement backup on by default (user opt-out);
   * destructive Clear stays disabled unless an explicit callback is wired.
   * No backend call, no security promise.
   */
  let {
    idPrefix = "proof",
    disabled = true,
    onClearBackups = undefined,
  }: {
    idPrefix?: string;
    disabled?: boolean;
    onClearBackups?: () => void;
  } = $props();

  // Preview defaults mirror planned product defaults: Ask each time, backup on.
  let fileChoice = $state<"ask" | "keep" | "delete">("ask");
  let replacementBackup = $state(true);
  let clearArmed = $state(false);
</script>

<section class="backup-panel" aria-label="Delete and backups (preview)">
  <h2 class="backup-heading">Delete and backups</h2>
  <p class="backup-lede">Preview only — mock controls, no backend wired. Preview defaults: Ask each time, backup on.</p>

  <fieldset class="backup-group" disabled={disabled}>
    <legend class="backup-legend">When removing downloads</legend>
    <label class="backup-radio" for={`${idPrefix}-ask`}>
      <input
        id={`${idPrefix}-ask`}
        class="backup-input"
        type="radio"
        name={`${idPrefix}-file-choice`}
        value="ask"
        bind:group={fileChoice}
        disabled={disabled}
      />
      <span class="backup-radio-text">Ask each time<span class="backup-sub">Show Keep files / Delete files.</span></span>
    </label>
    <label class="backup-radio" for={`${idPrefix}-keep`}>
      <input
        id={`${idPrefix}-keep`}
        class="backup-input"
        type="radio"
        name={`${idPrefix}-file-choice`}
        value="keep"
        bind:group={fileChoice}
        disabled={disabled}
      />
      <span class="backup-radio-text">Keep files<span class="backup-sub">Removes queue records. Finished files stay on disk. Unfinished partial (.surge) files may still be removed asynchronously by the daemon.</span></span>
    </label>
    <label class="backup-radio" for={`${idPrefix}-delete`}>
      <input
        id={`${idPrefix}-delete`}
        class="backup-input"
        type="radio"
        name={`${idPrefix}-file-choice`}
        value="delete"
        bind:group={fileChoice}
        disabled={disabled}
      />
      <span class="backup-radio-text">Delete files<span class="backup-sub">Also removes bytes from disk.</span></span>
    </label>
  </fieldset>

  <div class="backup-row">
    <label class="backup-check" for={`${idPrefix}-replacement`}>
      <input
        id={`${idPrefix}-replacement`}
        class="backup-input"
        type="checkbox"
        bind:checked={replacementBackup}
        disabled={disabled}
      />
      <span class="backup-check-text">Back up replaced files<span class="backup-sub">On by default. Planned: app-managed storage on the same volume. Preview only — no backend wired.</span></span>
    </label>
  </div>

  <div class="backup-clear">
    <p class="backup-warning" role="note">
      Clear backups permanently removes stored backup copies only on your explicit choice. This cannot be undone.
    </p>
    {#if !clearArmed}
      <button
        type="button"
        class="btn"
        disabled={disabled}
        title={disabled ? "Preview only — no backend wired" : undefined}
        onclick={() => {
          if (disabled) return;
          clearArmed = true;
        }}
      >
        Clear backups…
      </button>
    {:else}
      <div class="backup-clear-confirm" role="group" aria-label="Confirm clearing backups">
        <p class="backup-warning" role="alert">Remove all stored backup copies now?</p>
        <div class="backup-clear-actions">
          <button
            type="button"
            class="btn btn-danger"
            disabled={disabled || onClearBackups === undefined}
            title={onClearBackups === undefined ? "Preview only — no backend wired" : undefined}
            onclick={() => onClearBackups?.()}
          >
            {onClearBackups === undefined ? "Preview only — disabled" : "Clear all backups"}
          </button>
          <button type="button" class="btn" disabled={disabled} onclick={() => (clearArmed = false)}>
            Cancel
          </button>
        </div>
      </div>
    {/if}
    {#if disabled}
      <p class="backup-note" role="note">Preview only — controls render disabled until the real backend exists.</p>
    {/if}
  </div>
</section>

<style>
  .backup-panel {
    border: 1px solid var(--color-rule);
    background: var(--color-paper);
    padding: var(--space-md);
    min-width: 0;
    display: flex;
    flex-direction: column;
    gap: var(--space-sm);
  }
  .backup-heading {
    margin: 0;
    font-family: var(--font-ui);
    font-weight: 700;
    font-style: normal;
    font-size: var(--text-md);
    color: var(--color-ink);
  }
  .backup-lede {
    margin: 0;
    font-size: var(--text-sm);
    color: var(--color-muted);
    overflow-wrap: anywhere;
  }
  .backup-group {
    margin: 0;
    padding: 0;
    border: 0;
    display: flex;
    flex-direction: column;
    gap: var(--space-2xs);
    min-width: 0;
  }
  .backup-legend {
    font-family: var(--font-mono);
    font-size: var(--text-xs);
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.1em;
    color: var(--color-ink);
    padding: 0;
    margin-bottom: var(--space-2xs);
  }
  .backup-radio,
  .backup-check {
    display: flex;
    align-items: flex-start;
    gap: var(--space-xs);
    min-height: var(--control-h);
    padding: var(--space-2xs) var(--space-xs);
    border: 1px solid var(--color-rule);
    cursor: pointer;
    min-width: 0;
  }
  .backup-radio:has(.backup-input:checked) {
    border-color: var(--color-accent);
    background: var(--color-accent-wash);
  }
  .backup-radio:has(.backup-input:focus-visible),
  .backup-check:has(.backup-input:focus-visible) {
    outline: 2px solid var(--color-focus);
    outline-offset: 2px;
  }
  .backup-radio-text,
  .backup-check-text {
    display: flex;
    flex-direction: column;
    font-size: var(--text-sm);
    font-weight: 600;
    color: var(--color-ink);
    overflow-wrap: anywhere;
    min-width: 0;
  }
  .backup-sub {
    font-weight: 400;
    font-size: var(--text-sm);
    color: var(--color-muted);
  }
  .backup-input {
    width: 1.125rem;
    height: 1.125rem;
    flex: none;
    margin-top: 0.125rem;
    accent-color: var(--color-accent);
  }
  .backup-input:disabled {
    cursor: not-allowed;
    opacity: 0.55;
  }
  .backup-row {
    display: flex;
    flex-direction: column;
    gap: var(--space-2xs);
    min-width: 0;
  }
  .backup-clear {
    border-top: 1px solid var(--color-rule);
    padding-top: var(--space-sm);
    display: flex;
    flex-direction: column;
    gap: var(--space-xs);
    min-width: 0;
  }
  .backup-warning {
    margin: 0;
    font-size: var(--text-sm);
    line-height: 1.5;
    color: var(--color-ink);
    border: 1px solid var(--color-error);
    background: var(--color-error-wash);
    padding: var(--space-xs) var(--space-sm);
    overflow-wrap: anywhere;
  }
  .backup-clear-confirm {
    display: flex;
    flex-direction: column;
    gap: var(--space-xs);
    min-width: 0;
  }
  .backup-clear-actions {
    display: flex;
    flex-wrap: wrap;
    gap: var(--space-xs);
  }
  .backup-note {
    margin: 0;
    font-family: var(--font-mono);
    font-size: var(--text-xs);
    color: var(--color-neutral);
    overflow-wrap: anywhere;
  }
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
  .btn-danger {
    color: var(--color-error);
    border-color: var(--color-error);
    background: var(--color-error-wash);
  }
  .btn:disabled {
    opacity: 0.55;
    cursor: not-allowed;
  }
  :focus {
    outline: none;
  }
  :focus-visible {
    outline: 2px solid var(--color-focus);
    outline-offset: 2px;
  }
</style>
