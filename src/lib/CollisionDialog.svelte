<script lang="ts">
  import type { CollisionAction, CollisionPromptState } from "./queue/native-controller";
  import { COLLISION_FALLBACK_UNSUPPORTED_MESSAGE } from "./queue/native-controller";
  import { onDestroy } from "svelte";
  import {
    inertDialogBackgroundResult,
    restoreDialogBackground,
    trapFocusIndex,
  } from "./dialog-focus";

  let {
    prompt,
    onchoose,
    onunsupported,
    ondismiss,
  }: {
    prompt: CollisionPromptState | null;
    onchoose: (action: CollisionAction) => void;
    onunsupported: (message: string) => void;
    ondismiss: () => void;
  } = $props();

  let modalRoot = $state<HTMLDivElement | null>(null);
  let dialogEl = $state<HTMLDialogElement | null>(null);
  let cancelButton = $state<HTMLButtonElement | null>(null);
  let closeButton = $state<HTMLButtonElement | null>(null);
  // Set only when showModal() is unavailable. The dialog then stays visually
  // modal: an explicit backdrop plus `inert` on the page behind it give real
  // modality (no background clicks, focus, or screen-reader traversal) with
  // manual focus containment and Escape.
  let fallbackActive = $state(false);
  // Set when fallback modality cannot be guaranteed (for example the WebView
  // has no usable `inert`). The prompt is then failed closed once and this
  // flag prevents retrying a broken showModal/fallback loop.
  let fallbackUnsupported = $state(false);
  let inertedBackground: HTMLElement[] = [];
  let returnFocus: HTMLElement | null = null;

  const open = $derived(prompt !== null);
  const pending = $derived(prompt?.phase === "pending");
  const submitting = $derived(prompt?.phase === "submitting");
  const failed = $derived(prompt?.phase === "error");
  // Filename privacy: the daemon-supplied filename stays out of the DOM
  // until the user explicitly reveals it for this exact prompt. Identity
  // is handle + filename, so a new prompt or a changed filename can never
  // inherit a reveal. The derived guard below is synchronous — on the
  // render where the identity changes, `filenameRevealed` is already
  // false, so no frame can show the new filename before an effect runs.
  // Ordinary phase updates for the same handle/filename keep the key.
  const collisionKey = $derived(
    prompt ? `${prompt.handle}\0${prompt.filename}` : null,
  );
  let revealedKey = $state<string | null>(null);
  const filenameRevealed = $derived(
    collisionKey !== null && revealedKey === collisionKey,
  );

  $effect(() => {
    if (revealedKey !== null && revealedKey !== collisionKey) {
      revealedKey = null;
    }
  });

  function toggleFilename() {
    if (collisionKey === null) return;
    revealedKey = filenameRevealed ? null : collisionKey;
  }

  function clearBackgroundInert() {
    restoreDialogBackground(inertedBackground);
    inertedBackground = [];
  }

  function applyBackgroundInert() {
    // Re-apply from a clean slate so a re-open never leaks a previous list.
    clearBackgroundInert();
    const result = inertDialogBackgroundResult(modalRoot);
    inertedBackground = result.inerted;
    return result;
  }

  // Unmounting mid-fallback must not leave the page behind permanently inert.
  onDestroy(clearBackgroundInert);

  $effect(() => {
    const el = dialogEl;
    if (!el) return;
    if (open && fallbackUnsupported) return;
    if (open && !el.open) {
      if (typeof document !== "undefined") {
        const active = document.activeElement;
        returnFocus = active instanceof HTMLElement && active !== el ? active : null;
      }
      try {
        el.showModal();
        clearBackgroundInert();
        fallbackActive = false;
      } catch {
        // showModal() is unavailable (or this environment cannot run a modal).
        // A fallback is only safe if every part of the page behind the dialog
        // can be made inert. If `inert` is missing or does not reflect (old
        // WebViews), presenting interactive choices would leave the background
        // focusable, so fail closed instead of opening a broken modal.
        const result = applyBackgroundInert();
        if (!result.complete) {
          restoreDialogBackground(result.inerted);
          inertedBackground = [];
          fallbackActive = false;
          fallbackUnsupported = true;
          if (el.hasAttribute("open")) el.removeAttribute("open");
          onunsupported(COLLISION_FALLBACK_UNSUPPORTED_MESSAGE);
          return;
        }
        // Keep the prompt usable without ever leaving the page interactive:
        // render the dialog as a fixed overlay with a backdrop over the now
        // inert background.
        fallbackActive = true;
        el.setAttribute("open", "");
      }
    } else if (!open) {
      if (el.open) {
        try {
          el.close();
        } catch {
          // Already closed, detached, or mid-teardown; never strand the
          // fallback flags or the background inert state below.
        }
        // close() is unavailable on a non-conforming dialog shim; make sure the
        // fallback cannot stay visually open after the prompt is gone.
        if (el.hasAttribute("open")) el.removeAttribute("open");
      }
      clearBackgroundInert();
      fallbackActive = false;
      fallbackUnsupported = false;
      const target = returnFocus;
      returnFocus = null;
      if (target && target.isConnected) target.focus();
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
    // A native modal reports a backdrop click with the dialog as the target.
    // The fallback's scrim is a separate element, handled below.
    if (event.target !== dialogEl) return;
    abortDecision();
  }

  function handleBackdropPress(event: MouseEvent) {
    if (event.target !== event.currentTarget) return;
    abortDecision();
  }

  function choose(action: CollisionAction) {
    if (!pending) return;
    onchoose(action);
  }
</script>

<div class="collision-layer" bind:this={modalRoot}>
  {#if fallbackActive}
    <button
      type="button"
      class="collision-backdrop"
      aria-label="Dismiss and cancel"
      tabindex="-1"
      onmousedown={(event) => event.preventDefault()}
      onclick={handleBackdropPress}
    ></button>
  {/if}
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
          An existing file has the same name. Choose what Surgui should do.
        </p>

        <div class="collision-filename">
          <button
            type="button"
            class="collision-reveal"
            aria-expanded={filenameRevealed}
            onclick={toggleFilename}
          >
            {filenameRevealed ? "Hide filename" : "Reveal filename"}
          </button>
          <span class="collision-reveal-note">Filename may contain sensitive information.</span>
          {#if filenameRevealed}
            <p class="collision-revealed">
              <code class="collision-file">{prompt.filename}</code>
            </p>
          {/if}
        </div>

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
              Keeps the existing file and saves the new download under a numbered name. Nothing
              is overwritten.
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
</div>

<style>
  /* Hallmark · component: collision-dialog · genre: editorial
   * theme: existing silver-on-black workbench (tokens.css, dark only)
   * states: default · hover · focus-visible · active · disabled · loading · error
   * a11y: native modal dialog, labelled/described, Esc = Cancel, safe initial
   * focus. If showModal() is unavailable the fallback is only used when every
   * background sibling can be made inert and the value reflects; otherwise the
   * prompt fails closed so an unisolated page can never reach a live decision.
   */
  .collision-layer {
    /* A scrim is the one value the shared tokens do not carry; keep it local
       and named rather than inlining it at the use site. */
    --collision-scrim: rgb(0 0 0 / 0.62);
    display: contents;
  }

  .collision-backdrop {
    position: fixed;
    inset: 0;
    z-index: calc(var(--z-modal) - 1);
    margin: 0;
    padding: 0;
    border: 0;
    border-radius: 0;
    background: var(--collision-scrim);
    cursor: default;
  }

  .collision-dialog {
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
    background: var(--collision-scrim);
  }

  /* showModal() unavailable: a dialog opened with only the `open` attribute is
     not centred, layered, or made modal by the UA. Pin it above the explicit
     backdrop and keep the background inert until it closes. */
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

  .collision-filename {
    display: flex;
    flex-wrap: wrap;
    align-items: baseline;
    gap: var(--space-2xs) var(--space-sm);
    min-width: 0;
  }

  .collision-reveal {
    display: inline-flex;
    align-items: center;
    min-height: 1.75rem;
    margin: 0;
    padding: 0;
    border: 0;
    background: none;
    font: inherit;
    font-family: var(--font-mono);
    font-size: var(--text-xs);
    font-weight: 600;
    letter-spacing: 0.04em;
    color: var(--color-ink-2);
    text-decoration: underline;
    text-underline-offset: 2px;
    white-space: nowrap;
    cursor: pointer;
  }

  @media (hover: hover) {
    .collision-reveal:hover {
      color: var(--color-ink);
    }
  }

  .collision-reveal:active {
    transform: translateY(1px);
  }

  .collision-reveal-note {
    font-size: var(--text-xs);
    line-height: 1.5;
    color: var(--color-muted);
  }

  .collision-revealed {
    flex-basis: 100%;
    margin: 0;
    min-width: 0;
    overflow-wrap: anywhere;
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
    .collision-btn:active:not(:disabled),
    .collision-reveal:active {
      transform: none;
    }
  }
</style>
