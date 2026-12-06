<script lang="ts">
  import type { Snippet } from 'svelte';
  import Icon from '$lib/Icon.svelte';

  interface Props {
    title: string;
    /** 说明这里将出现什么，以及怎样让它出现 */
    description?: string;
    icon?: string;
    tone?: 'neutral' | 'error';
    /** 下一步操作 */
    children?: Snippet;
  }
  let { title, description, icon, tone = 'neutral', children }: Props = $props();
</script>

<div class="bb-empty" class:is-error={tone === 'error'} role={tone === 'error' ? 'alert' : 'status'}>
  {#if icon}<Icon name={icon} class="size-6" />{/if}
  <p class="bb-empty-title">{title}</p>
  {#if description}<p class="bb-empty-desc">{description}</p>{/if}
  {#if children}<div class="bb-empty-actions">{@render children()}</div>{/if}
</div>

<style>
  .bb-empty {
    display: flex;
    flex-direction: column;
    align-items: center;
    gap: 0.375rem;
    padding: 2.5rem 1rem;
    color: var(--bb-subtle);
    text-align: center;
  }
  .bb-empty-title { font-size: 0.875rem; font-weight: 600; color: var(--color-base-content); }
  .is-error .bb-empty-title { color: var(--bb-down); }
  .bb-empty-desc { max-width: 52ch; font-size: 0.8125rem; color: var(--bb-muted); }
  .bb-empty-actions { display: flex; flex-wrap: wrap; justify-content: center; gap: 0.5rem; margin-top: 0.625rem; }
</style>
