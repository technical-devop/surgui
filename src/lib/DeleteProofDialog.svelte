<script lang="ts">
  /**
   * DeleteProofDialog — preview-only visual proof.
   * No backend call. Confirm stays disabled unless an explicit callback
   * is wired; the fixture harness passes none, so it renders disabled
   * with an honest "Preview only" note.
   */
  let {
    open = false,
    targets = [],
    rememberDefault = false,
    onClose = undefined,
    onConfirm = undefined,
  }: {
    open?: boolean;
    targets: { id: string; name: string }[];
    rememberDefault?: boolean;
    onClose?: () => void;
    onConfirm?: (choice: "keep" | "delete", remember: boolean) => void;
  } = $props();

  let choice = $state<"keep" | "delete">("keep");
  let remember = $state(rememberDefault);
  let panelEl = $state<HTMLElement | null>(null);
  let opener: Element | null = null;

  $effect(() => {
    if (open) {
      opener = document.activeElement;
      choice = "keep";
      remember = rememberDefault;
      queueMicrotask(() => {
        panelEl?.querySelector<HTMLInputElement>('input[name="proof-delete-choice"]')?.focus();
      });
      const onKey = (event: KeyboardEvent) => {
        if (event.key === "Escape") {
          event.preventDefault();
          onClose?.();
        }
        if (event.key === "Tab" && panelEl) {
          const focusables = Array.from(
            panelEl.querySelectorAll<HTMLElement>(
              'button:not([disabled]), input:not([disabled]), [tabindex]:not([tabindex="-1"])',
            ),
          ).filter((el) => el.offsetParent !== null || el === document.activeElement);
          if (focusables.length === 0) return;
          const first = focusables[0];
          const last = focusables[focusables.length - 1];
          if (event.shiftKey && document.activeElement === first) {
            event.preventDefault();
            last.focus();
          } else if (!event.shiftKey && document.activeElement === last) {
            event.preventDefault();
            first.focus();
          }
        }
      };
      document.addEventListener("keydown", onKey);
      const prevOverflow = document.body.style.overflow;
      document.body.style.overflow = "hidden";
      return () => {
        document.removeEventListener("keydown", onKey);
        document.body.style.overflow = prevOverflow;
        (opener as HTMLElement | null)?.focus?.();
      };
    }
  });

  const count = $derived(targets.length);
  const canConfirm = $derived(typeof onConfirm === "function");
</script>

{#if open}
  <!-- svelte-ignore a11y_click_events_have_key_events a11y_no_static_element_interactions -->
  <div
    class="proof-backdrop"
    onclick={(event) => {
      if (event.target === event.currentTarget) onClose?.();
    }}
  >
    <div
      class="proof-dialog"
      role="dialog"
      aria-modal="true"
      aria-labelledby="proof-delete-title"
      aria-describedby="proof-delete-desc"
      bind:this={panelEl}
    >
      <h2 class="proof-title" id="proof-delete-title">Delete {count} download{count === 1 ? "" : "s"}?</h2>
      <p class="proof-desc" id="proof-delete-desc">
        {#if count > 0}
          {targets
            .slice(0, 2)
            .map((t) => t.name)
            .join(", ")}{count > 2 ? ` and ${count - 2} more` : ""} will be removed from the queue.
        {:else}
          No downloads selected.
        {/if}
        Choose what happens to files already on disk. Preview only — nothing is deleted here. Selection stays disabled until the real backend exists.
      </p>
      <fieldset class="proof-choices">
        <legend class="proof-legend">Files on disk</legend>
        <label class="proof-radio" for="proof-keep">
          <input
            id="proof-keep"
            class="proof-input"
            type="radio"
            name="proof-delete-choice"
            value="keep"
            bind:group={choice}
            disabled={!canConfirm}
          />
          <span class="proof-radio-text">Keep files<span class="proof-sub">Removes queue records. Finished files stay on disk. Unfinished partial (.surge) files may still be removed asynchronously by the daemon.</span></span>
        </label>
        <label class="proof-radio" for="proof-remove">
          <input
            id="proof-remove"
            class="proof-input"
            type="radio"
            name="proof-delete-choice"
            value="delete"
            bind:group={choice}
            disabled={!canConfirm}
          />
          <span class="proof-radio-text">Delete files<span class="proof-sub">Also removes downloaded bytes from disk.</span></span>
        </label>
      </fieldset>
      <label class="proof-remember" for="proof-remember">
        <input id="proof-remember" class="proof-input proof-input-small" type="checkbox" bind:checked={remember} disabled={!canConfirm} />
        <span class="proof-remember-text">Remember my answer</span>
      </label>
      <div class="proof-actions">
        <button type="button" class="btn" onclick={() => onClose?.()}>Cancel</button>
        <button
          type="button"
          class="btn btn-danger"
          disabled={!canConfirm || count === 0}
          title={!canConfirm ? "Preview only — no backend wired" : undefined}
          onclick={() => onConfirm?.(choice, remember)}
        >
          {canConfirm ? `Delete ${count} item${count === 1 ? "" : "s"}` : "Preview only — disabled"}
        </button>
      </div>
      {#if !canConfirm}
        <p class="proof-note" role="note">Preview only — the destructive action is callback-gated until the real backend exists.</p>
      {/if}
    </div>
  </div>
{/if}

<style>
  .proof-backdrop {
    position: fixed;
    inset: 0;
    z-index: var(--z-modal);
    display: flex;
    align-items: center;
    justify-content: center;
    padding: var(--space-md);
    background: color-mix(in oklab, var(--color-paper) 55%, transparent);
    min-width: 0;
  }
  .proof-dialog {
    width: min(28rem, 100%);
    min-width: 0;
    background: var(--color-paper-2);
    border: 1px solid var(--color-rule-2);
    padding: var(--space-md);
  }
  .proof-title {
    margin: 0;
    font-family: var(--font-ui);
    font-weight: 700;
    font-style: normal;
    font-size: var(--text-md);
    color: var(--color-ink);
    overflow-wrap: anywhere;
  }
  .proof-desc {
    margin: var(--space-xs) 0 0;
    font-size: var(--text-sm);
    line-height: 1.5;
    color: var(--color-muted);
    overflow-wrap: anywhere;
  }
  .proof-choices {
    margin: var(--space-sm) 0 0;
    padding: 0;
    border: 0;
    display: flex;
    flex-direction: column;
    gap: var(--space-2xs);
    min-width: 0;
  }
  .proof-legend {
    font-family: var(--font-mono);
    font-size: var(--text-xs);
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.1em;
    color: var(--color-ink);
    padding: 0;
    margin-bottom: var(--space-2xs);
  }
  .proof-radio {
    display: flex;
    align-items: flex-start;
    gap: var(--space-xs);
    min-height: var(--control-h);
    padding: var(--space-2xs) var(--space-xs);
    border: 1px solid var(--color-rule);
    cursor: pointer;
    min-width: 0;
  }
  .proof-radio:has(.proof-input:checked) {
    border-color: var(--color-accent);
    background: var(--color-accent-wash);
  }
  .proof-radio:has(.proof-input:focus-visible) {
    outline: 2px solid var(--color-focus);
    outline-offset: 2px;
  }
  .proof-radio-text {
    display: flex;
    flex-direction: column;
    font-size: var(--text-sm);
    font-weight: 600;
    color: var(--color-ink);
    overflow-wrap: anywhere;
    min-width: 0;
  }
  .proof-sub {
    font-weight: 400;
    font-size: var(--text-sm);
    color: var(--color-muted);
  }
  .proof-input {
    width: 1.125rem;
    height: 1.125rem;
    flex: none;
    margin-top: 0.125rem;
    accent-color: var(--color-accent);
  }
  .proof-input-small {
    width: 1rem;
    height: 1rem;
  }
  .proof-remember {
    display: flex;
    align-items: center;
    gap: var(--space-2xs);
    margin-top: var(--space-sm);
    min-height: 2rem;
    cursor: pointer;
    min-width: 0;
  }
  .proof-remember-text {
    font-size: var(--text-xs);
    color: var(--color-muted);
    white-space: nowrap;
  }
  .proof-actions {
    display: flex;
    flex-wrap: wrap;
    gap: var(--space-xs);
    margin-top: var(--space-sm);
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
    background: var(--color-paper);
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
  .proof-note {
    margin: var(--space-xs) 0 0;
    font-family: var(--font-mono);
    font-size: var(--text-xs);
    color: var(--color-neutral);
    overflow-wrap: anywhere;
  }
</style>
