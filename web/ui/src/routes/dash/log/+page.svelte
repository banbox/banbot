<script lang="ts">
  import { displayTimezone } from '$lib/stores/timezone';
  import { formatLogTimes } from '$lib/dateutil';
  import { onMount } from 'svelte';
  import {getAccApi} from '$lib/netio';
  import * as m from '$lib/paraglide/messages';
  import {alerts} from "$lib/stores/alerts";
  import { acc } from '$lib/dash/store';
  import { watchDashboard } from '$lib/dash/events';
  import { mergeLogTail } from '$lib/dash/log-tail';
  import { filterLogs, logTopic } from '$lib/dash/log-topic';
  import { page } from '$app/state';
  import { goto } from '$app/navigation';
  import { localizeHref } from '$lib/paraglide/runtime';

  let logs = $state('');
  let logStart = $state(-1);
  let loadingLogs = $state(false);
  let keepHistory = false;
  let request = 0;
  let dashboardAccount: typeof $acc | undefined;
  const topic = $derived(typeof window !== 'undefined' ? logTopic(page.url.searchParams.get('topic')) : '');
  const visibleLogs = $derived(filterLogs(logs, topic));
  const topics = {
    process: m.live_process, market: m.live_market_freshness,
    connection: m.live_execution_connection, reconciliation: m.live_reconciliation
  };

  function selectTopic(value: string) {
    const url = new URL(page.url.href);
    if (value) url.searchParams.set('topic', value);
    else url.searchParams.delete('topic');
    void goto(url);
  }

  async function loadLogs(mode: 'manual' | 'older' | 'live', isCurrent = () => true) {
    if(loadingLogs) return;
    const end = mode === 'older' ? logStart : -1;
    if(end === 0) {
      alerts.info(m.no_more_logs());
      return;
    }
    const account = $acc;
    const started = ++request;
    loadingLogs = mode !== 'live';
    const rsp = await getAccApi('/log', {
      end,
      limit: 20480
    }).finally(() => {
      if (started === request) loadingLogs = false;
    });
    if (!isCurrent() || started !== request || account !== $acc) return;
    if(rsp.code != 200) {
      if (mode !== 'live') alerts.error(rsp.msg || 'load logs failed');
      return;
    }
    const slice = { start: rsp.start, text: rsp.data as string };
    const result = mode === 'live' && keepHistory ? mergeLogTail({ start: logStart, text: logs }, slice)
      : mode === 'older' && end >= 0 ? { start: slice.start, text: slice.text + logs } : slice;
    keepHistory = result !== slice;
    logs = result.text;
    logStart = result.start;
  }

  onMount(() => {
    const stop = watchDashboard(['logs'], async (_, isCurrent) => {
      if (dashboardAccount !== $acc) {
        dashboardAccount = $acc;
        request++;
        loadingLogs = false;
        logs = '';
        logStart = -1;
        keepHistory = false;
      }
      await loadLogs('live', isCurrent);
    });
    return () => { request++; stop(); };
  });
</script>

<div class="card bg-base-100">
  <div class="card-body p-4">
    <div class="mb-3 flex flex-wrap items-center justify-between gap-2">
      <h2 class="text-xl font-semibold text-base-content">{m.system_logs()}</h2>
      <div class="flex flex-wrap items-center gap-2">
        {#if topic === 'connection' || topic === 'reconciliation'}
          <a class="link link-primary text-sm" href={localizeHref('/dash/exec')}>{m.exec_title()}</a>
        {/if}
        <label class="flex items-center gap-2 text-sm">
          {m.wp15_log_topic()}
          <select class="select select-sm w-auto" value={topic} onchange={(event) => selectTopic(event.currentTarget.value)}>
            <option value="">{m.all()}</option>
            {#each Object.entries(topics) as [value, label] (value)}
              <option {value}>{label()}</option>
            {/each}
          </select>
        </label>
        <button class="btn btn-sm btn-primary" onclick={() => loadLogs('manual')} disabled={loadingLogs}>
          {m.refresh()}
        </button>
      </div>
    </div>
    
    <div class="bg-base-200/50 rounded-lg p-4">
      {#if logStart > 0}
        <button class="link link-primary link-hover" onclick={() => loadLogs('older')} disabled={loadingLogs}>{loadingLogs ? m.loading() : m.load_more()}</button>
      {/if}
      {#if topic && !visibleLogs}
        <p class="mt-2 text-sm text-base-content/75">{m.wp15_log_no_matches()}</p>
      {:else if !visibleLogs}
        <p class="mt-2 text-sm text-base-content/75">{m.no_data()}</p>
      {:else}
        <pre class="whitespace-pre-wrap break-all font-mono text-sm text-base-content/80">{formatLogTimes(visibleLogs, $displayTimezone)}</pre>
      {/if}
    </div>
  </div>
</div>
