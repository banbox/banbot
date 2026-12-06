<script lang="ts">
  const icons = {
    info: 'M13 16h-1v-4h-1m1-4h.01M21 12a9 9 0 11-18 0 9 9 0 0118 0z',
    success: 'M9 12l2 2 4-4m6 2a9 9 0 11-18 0 9 9 0 0118 0z',
    warning: 'M12 9v2m0 4h.01m-6.938 4h13.856c1.54 0 2.502-1.667 1.732-3L13.732 4c-.77-1.333-2.694-1.333-3.464 0L3.34 16c-.77 1.333.192 3 1.732 3z',
    error: 'M10 14l2-2m0 0l2-2m-2 2l-2-2m2 2l2 2m7-2a9 9 0 11-18 0 9 9 0 0118 0z'
  };

  interface AlertProps {
    type: 'info' | 'success' | 'warning' | 'error';
    text: string;
  }

  let {type = 'info', text = ''}: AlertProps = $props();
</script>

<div role="alert" class="bb-toast bb-toast-{type}">
  <svg xmlns="http://www.w3.org/2000/svg" class="bb-toast-icon" fill="none" viewBox="0 0 24 24" aria-hidden="true">
    <path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d={icons[type]} />
  </svg>
  <pre>{text}</pre>
</div>

<style>
  .bb-toast {
    position: fixed;
    top: calc(var(--bb-topbar-h) + 0.5rem);
    left: 50%;
    z-index: 50;
    display: flex;
    align-items: flex-start;
    gap: 0.5rem;
    width: max-content;
    max-width: min(32rem, calc(100vw - 1.5rem));
    padding: 0.625rem 0.875rem;
    border: 1px solid var(--color-base-300);
    border-radius: var(--radius-box);
    background: var(--color-base-100);
    color: var(--color-base-content);
    box-shadow: 0 12px 28px -12px rgb(0 0 0 / 0.35);
    transform: translateX(-50%);
    pointer-events: auto;
    animation: bb-toast-in 200ms var(--bb-ease);
  }
  .bb-toast-icon { flex: none; width: 1.125rem; height: 1.125rem; margin-top: 0.0625rem; stroke: currentColor; }
  .bb-toast-info .bb-toast-icon { color: var(--color-info); }
  .bb-toast-success .bb-toast-icon { color: var(--bb-up); }
  .bb-toast-warning .bb-toast-icon { color: var(--color-warning); }
  .bb-toast-error .bb-toast-icon { color: var(--bb-down); }
  .bb-toast-error { border-color: color-mix(in oklab, var(--bb-down) 45%, var(--color-base-300)); }
  pre {
    min-width: 0;
    font-family: inherit;
    font-size: 0.8125rem;
    line-height: 1.45;
    white-space: pre-wrap;
    overflow-wrap: anywhere;
  }
  @keyframes bb-toast-in {
    from { opacity: 0; transform: translate(-50%, -0.375rem); }
    to { opacity: 1; transform: translate(-50%, 0); }
  }
</style>
