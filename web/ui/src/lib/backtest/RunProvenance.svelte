<script lang="ts">
  import { fmtTime } from '$lib/dateutil';
  import * as m from '$lib/paraglide/messages.js';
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

  const date = $derived({ format: (ms: number) => fmtTime(ms, $displayTimezone) });
  const missing = $derived(loading ? m.loading() :
    lookupFailed ? m.u5_provenance_unavailable() : m.u5_provenance_missing());
</script>

<dl class="grid gap-x-6 gap-y-2 text-[0.8125rem] md:grid-cols-3" aria-label={m.u5_provenance_title()}>
  <div class="min-w-0">
    <dt class="bb-subtle text-xs">{m.u5_provenance_source()}</dt>
    <dd class="break-words" class:font-medium={!!source} class:bb-muted={!source}>{source || missing}</dd>
  </div>
  <div class="min-w-0">
    <dt class="bb-subtle text-xs">{m.u5_provenance_train()}</dt>
    <dd class="tabular-nums" class:bb-muted={!train}>{train ? date.format(train[0]) + ' – ' + date.format(train[1]) : missing}</dd>
  </div>
  <div class="min-w-0">
    <dt class="bb-subtle text-xs">{test ? m.u5_provenance_rolling_test() : m.u5_provenance_test()}</dt>
    <dd class="tabular-nums" class:bb-muted={!test}>
      {#if test}
        {date.format(test[0])} – {date.format(test[1])}
        <code class="bb-muted block text-xs">windows.jsonl</code>
        {#if skipped}<span class="block text-warning">{m.u5_provenance_skipped()}</span>{/if}
      {:else}
        {missing}
      {/if}
    </dd>
  </div>
</dl>
