<script lang="ts">
  import { acc } from '$lib/dash/store';
  import * as m from '$lib/paraglide/messages';
  import { localizeHref } from '$lib/paraglide/runtime';
  import { site } from '$lib/stores/site';
  import { PageHeader, EmptyState } from '$lib/ui';
  import { configAccountIdentity } from './config-edit';
  import Settings from './Settings.svelte';
</script>

{#if $acc.account && $acc.token}
  {#key configAccountIdentity($acc)}
    <Settings />
  {/key}
{:else if $site.apiReady}
  <div class="bb-page bb-page-narrow">
    <PageHeader title={m.config()} />
    <EmptyState icon="setting" title={m.dash_settings_no_account()}>
      <a class="btn btn-sm" href={localizeHref('/dash')}>{m.bot_list()}</a>
    </EmptyState>
  </div>
{/if}
