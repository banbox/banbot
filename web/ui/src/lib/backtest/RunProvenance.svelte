<script lang="ts">
  import * as m from '$lib/paraglide/messages.js';
  import { getLocale } from '$lib/paraglide/runtime.js';
  import { displayTimezone } from '$lib/stores/timezone';

  let {
    source, train, test, skipped = false, loading = false, lookupFailed = false
  }: {
    source?: string;
    train?: [number, number];
    test?: [number, number];
    skipped?: boolean;
    loading?: boolean;
    lookupFailed?: boolean;
  } = $props();

  const date = $derived(new Intl.DateTimeFormat(getLocale(), {
    dateStyle: 'medium', timeStyle: 'medium', timeZone: $displayTimezone
  }));
  const missing = $derived(loading ? m.loading() :
    lookupFailed ? m.u5_provenance_unavailable() : m.u5_provenance_missing());
</script>

<dl class="grid gap-x-5 gap-y-2 text-sm md:grid-cols-3" aria-label={m.u5_provenance_title()}>
  <div>
    <dt>{m.u5_provenance_source()}</dt>
    <dd class="break-words font-medium">{source || missing}</dd>
  </div>
  <div>
    <dt>{m.u5_provenance_train()}</dt>
    <dd class="tabular-nums">{train ? date.format(train[0]) + ' → ' + date.format(train[1]) : missing}</dd>
  </div>
  <div>
    <dt>{test ? m.u5_provenance_rolling_test() : m.u5_provenance_test()}</dt>
    <dd class="tabular-nums">
      {#if test}
        {date.format(test[0])} → {date.format(test[1])}
        <code class="block text-xs">windows.jsonl</code>
        {#if skipped}<span class="block">{m.u5_provenance_skipped()}</span>{/if}
      {:else}
        {missing}
      {/if}
    </dd>
  </div>
</dl>
