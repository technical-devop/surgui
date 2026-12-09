<script lang="ts">
  import type { CollisionAction, CollisionPromptState } from "./queue/native-controller";
  import { trapFocusIndex } from "./dialog-focus";

  let {
    prompt,
    onchoose,
    ondismiss,
  }: {
    prompt: CollisionPromptState | null;
    onchoose: (action: CollisionAction) => void;
    ondismiss: () => void;
  } = $props();

  let dialogEl = $state<HTMLDialogElement | null>(null);
  let cancelButton = $state<HTMLButtonElement | null>(null);
  let closeButton = $state<HTMLButtonElement | null>(null);
  // Set only when showModal() is unavailable. The dialog then renders as a
  // centred non-modal overlay with manual focus containment and Escape.
  let fallbackActive = $state(false);
  let returnFocus: HTMLElement | null = null;

  const open = $derived(prompt !== null);
  const pending = $derived(prompt?.phase === "pending");
  const submitting = $derived(prompt?.phase === "submitting");
  const failed = $derived(prompt?.phase === "error");
  const anywaysName = $derived.by(() => {
    const name = prompt?.filename ?? "";
    const dot = name.lastIndexOf(".");
    if (dot > 0) return `${name.slice(0, dot)} (1)${name.slice(dot)}`;
    return `${name} (1)`;
  });

  $effect(() => {
    const el = dialogEl;
    if (!el) return;
    if (open && !el.open) {
      if (typeof document !== "undefined") {
        const active = document.activeElement;
        returnFocus = active instanceof HTMLElement && active !== el ? active : null;
      }
      try {
        el.showModal();
        fallbackActive = false;
      } catch {
        // Explicit non-hanging fallback: render the same prompt non-modally,
        // keep focus inside it with handleKeydown, and allow Escape to abort.
        fallbackActive = true;
        el.setAttribute("open", "");
      }
    } else if (!open) {
      if (el.open) el.close();
      if (fallbackActive) {
        const target = returnFocus;
        returnFocus = null;
        fallbackActive = false;
        target?.focus();
      }
    }
  });

  // First focus is the least destructive choice: Cancel. Focus never enters
  // the page behind the modal; the native dialog traps it.
  $effect(() => {
    if (open && pending) {
      cancelButton?.focus();
    }
  });

  // Every action is disabled while submitting. Keep focus on the dialog
  // itself so it does not fall back to the page or browser chrome.
  $effect(() => {
    if (open && submitting) {
      dialogEl?.focus();
    }
  });

  $effect(() => {
    if (open && failed) {
      closeButton?.focus();
    }
  });

  function abortDecision() {
    // Escape/backdrop while pending means Cancel; while failed it only
    // dismisses the terminal notice (never retries).
    if (pending) onchoose("cancel");
    else if (failed) ondismiss();
  }

  function handleCancel(event: Event) {
    // Escape is always handled by the app so the decision contract stays in
    // one place.
    event.preventDefault();
    abortDecision();
  }

  function handleKeydown(event: KeyboardEvent) {
    if (!fallbackActive) return;
    if (event.key === "Escape") {
      event.preventDefault();
      abortDecision();
      return;
    }
    if (event.key !== "Tab") return;
    const focusables = dialogEl
      ? Array.from(
          dialogEl.querySelectorAll<HTMLElement>(
            "button:not([disabled]), [href], input:not([disabled]), select:not([disabled]), textarea:not([disabled]), [tabindex]:not([tabindex='-1'])",
          ),
        ).filter((element) => element.tabIndex >= 0)
      : [];
    const active = typeof document !== "undefined" ? document.activeElement : null;
    const activeIndex =
      active instanceof HTMLElement ? focusables.indexOf(active) : -1;
    const nextIndex = trapFocusIndex(focusables.length, activeIndex, event.shiftKey);
    event.preventDefault();
    if (nextIndex < 0) {
      dialogEl?.focus();
      return;
    }
    focusables[nextIndex]?.focus();
  }

  function handleBackdropClick(event: MouseEvent) {
    // A non-modal <dialog> has no ::backdrop hit target, so a click on the
    // dialog element itself is the fallback's background click.
    if (!fallbackActive || event.target !== dialogEl) return;
    abortDecision();
  }

  function choose(action: CollisionAction) {
    if (!pending) return;
    onchoose(action);
  }
</script>

<dialog
  class="collision-dialog"
  class:busy={submitting}
  class:fallback={fallbackActive}
  bind:this={dialogEl}
  tabindex="-1"
  aria-labelledby="collision-title"
  aria-describedby="collision-desc"
  aria-busy={submitting ? "true" : undefined}
  aria-modal={fallbackActive ? "true" : undefined}
  oncancel={handleCancel}
  onkeydown={handleKeydown}
  onclick={handleBackdropClick}
>
  {#if prompt}
    <div class="collision-body">
      <p class="collision-eyebrow">Destination collision</p>
      <h2 class="collision-title" id="collision-title">A file with this name already exists</h2>

      <p class="collision-lead" id="collision-desc">
        The download folder already contains a file named
        <code class="collision-file">{prompt.filename}</code>. Choose what Surgui should do.
      </p>

      <dl class="collision-options">
        <div class="collision-option">
          <dt>Replace</dt>
          <dd>
            Replaces the existing file only when the new download finishes. The existing file is
            moved aside to a backup beside it before the new file is put in place, so nothing is
            deleted. If the existing file changes first, the replace is refused and both files stay.
          </dd>
        </div>
        <div class="collision-option">
          <dt>Download anyways</dt>
          <dd>
            Keeps the existing file and saves the new download under a numbered name such as
            <code>{anywaysName}</code>. Nothing is overwritten.
          </dd>
        </div>
        <div class="collision-option">
          <dt>Cancel</dt>
          <dd>Discards this decision. Nothing is downloaded or replaced.</dd>
        </div>
      </dl>

      {#if submitting}
        <p class="collision-status" role="status">Applying your choice…</p>
      {/if}

      {#if failed}
        <p class="collision-error" role="alert">{prompt.error}</p>
        <p class="collision-status">
          The decision was consumed. It is not retried automatically; check the queue before
          adding the link again.
        </p>
        <div class="collision-actions">
          <button
            type="button"
            class="collision-btn is-primary"
            bind:this={closeButton}
            onclick={ondismiss}
          >
            Close
          </button>
        </div>
      {:else}
        <div class="collision-actions">
          <button
            type="button"
            class="collision-btn"
            onclick={() => choose("replace")}
            disabled={!pending}
          >
            Replace
          </button>
          <button
            type="button"
            class="collision-btn is-primary"
            onclick={() => choose("download_anyway")}
            disabled={!pending}
          >
            Download anyways
          </button>
          <button
            type="button"
            class="collision-btn"
            bind:this={cancelButton}
            onclick={() => choose("cancel")}
            disabled={!pending}
          >
            Cancel
          </button>
        </div>
        <p class="collision-note">
          This choice can be used once. If the connection drops, nothing is retried automatically.
        </p>
      {/if}
    </div>
  {/if}
</dialog>

<style>
  /* Hallmark · component: collision-dialog · genre: editorial
   * theme: existing silver-on-black workbench (tokens.css, dark only)
   * states: default · hover · focus-visible · active · disabled · loading · error
   * a11y: native modal dialog, labelled/described, Esc = Cancel, safe initial
   * focus, non-modal focus-contained fallback when showModal() is unavailable
   */
  .collision-dialog {
    /* A scrim is the one value the shared tokens do not carry; keep it local
       and named rather than inlining it at the use site. */
    --collision-scrim: rgb(0 0 0 / 0.62);
    width: min(34rem, calc(100vw - 2rem));
    max-width: 100%;
    max-height: calc(100dvh - 2rem);
    margin: auto;
    padding: 0;
    border: 1px solid var(--color-rule-2);
    border-radius: 0;
    background: var(--color-paper-2);
    color: var(--color-ink);
    box-shadow: 0 0 0 1px var(--color-paper), 0 1.5rem 4rem var(--collision-scrim);
    overflow: auto;
  }

  .collision-dialog::backdrop {
    background: var(--collision-scrim, rgb(0 0 0 / 0.62));
  }

  /* showModal() unavailable: a non-modal <dialog> is not centred or layered
     by the UA. Pin it explicitly and keep it above the page. */
  .collision-dialog.fallback {
    position: fixed;
    inset: 0;
    margin: auto;
    height: fit-content;
    z-index: var(--z-modal);
  }

  .collision-body {
    display: flex;
    flex-direction: column;
    gap: var(--space-sm);
    padding: var(--space-lg);
    min-width: 0;
  }

  .collision-eyebrow {
    margin: 0;
    font-family: var(--font-mono);
    font-size: var(--text-xs);
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.14em;
    color: var(--color-muted);
  }

  .collision-title {
    margin: 0;
    font-family: var(--font-ui);
    font-style: normal;
    font-weight: 700;
    font-size: var(--text-lg);
    line-height: 1.2;
    color: var(--color-ink);
    overflow-wrap: anywhere;
    min-width: 0;
  }

  .collision-lead {
    margin: 0;
    font-size: var(--text-base);
    line-height: 1.5;
    color: var(--color-ink-2);
    overflow-wrap: anywhere;
    min-width: 0;
  }

  code {
    font-family: var(--font-mono);
    font-size: var(--text-sm);
    overflow-wrap: anywhere;
  }

  .collision-file {
    display: inline;
    color: var(--color-ink);
    background: var(--color-paper-3);
    border: 1px solid var(--color-rule);
    padding: 0 var(--space-2xs);
  }

  .collision-options {
    display: flex;
    flex-direction: column;
    gap: var(--space-sm);
    margin: var(--space-2xs) 0 0;
    padding: var(--space-sm) 0 0;
    border-top: 1px solid var(--color-rule);
  }

  .collision-option {
    display: flex;
    flex-direction: column;
    gap: var(--space-2xs);
    min-width: 0;
  }

  .collision-option dt {
    font-family: var(--font-mono);
    font-size: var(--text-xs);
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.08em;
    color: var(--color-ink);
  }

  .collision-option dd {
    margin: 0;
    font-size: var(--text-sm);
    line-height: 1.5;
    color: var(--color-muted);
    overflow-wrap: anywhere;
  }

  .collision-option code {
    color: var(--color-ink-2);
  }

  .collision-status {
    margin: 0;
    font-size: var(--text-sm);
    line-height: 1.5;
    color: var(--color-muted);
  }

  .collision-error {
    margin: 0;
    font-size: var(--text-sm);
    line-height: 1.5;
    color: var(--color-error);
    border: 1px solid var(--color-error);
    background: var(--color-error-wash);
    padding: var(--space-sm) var(--space-md);
    overflow-wrap: anywhere;
    min-width: 0;
  }

  .collision-actions {
    display: flex;
    flex-wrap: wrap;
    justify-content: flex-end;
    gap: var(--space-xs);
    margin-top: var(--space-2xs);
    min-width: 0;
  }

  .collision-btn {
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
    background: var(--color-paper-3);
    border: 1px solid var(--color-rule-2);
    border-radius: 0;
    padding: 0 var(--space-md);
    white-space: nowrap;
    cursor: pointer;
  }

  .collision-btn.is-primary {
    color: var(--color-accent-ink);
    background: var(--color-accent);
    border-color: var(--color-accent);
  }

  .collision-btn:disabled {
    opacity: 0.55;
    cursor: not-allowed;
  }

  .collision-dialog.busy .collision-btn {
    cursor: progress;
  }

  @media (hover: hover) {
    .collision-btn:hover:not(:disabled) {
      border-color: var(--color-ink-2);
    }
  }

  .collision-btn:active:not(:disabled) {
    transform: translateY(1px);
  }

  .collision-btn:focus-visible,
  .collision-dialog:focus-visible,
  .collision-dialog :focus-visible {
    outline: 2px solid var(--color-focus);
    outline-offset: 2px;
  }

  .collision-note {
    margin: 0;
    font-size: var(--text-xs);
    line-height: 1.5;
    color: var(--color-neutral);
  }

  @media (max-width: 30rem) {
    .collision-body {
      padding: var(--space-md);
    }
    .collision-actions {
      flex-direction: column;
      align-items: stretch;
    }
    .collision-btn {
      width: 100%;
    }
  }

  @media (prefers-reduced-motion: reduce) {
    .collision-btn:active:not(:disabled) {
      transform: none;
    }
  }
</style>
