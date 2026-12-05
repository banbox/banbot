<script lang="ts">
  import { onMount } from 'svelte';
  import { page } from '$app/state';
  import * as m from '../../../lib/paraglide/messages.js';
  import { getLocale, localizeHref } from '$lib/paraglide/runtime.js'
  import { getApi, postApi, type ApiResult } from '$lib/netio';
  import { getTrials, listTasks, type Task, type Trial } from '$lib/optimize/api';
  import type { BtTask } from '$lib/dev/types';
  import {
    canStop, dashboardHref, isActive, preselection, previewRequest,
    type Check, type Environment, type LivePreview, type Options, type Preview, type Run, type Source
  } from './deploy';

  const api = '/dev/deploy';
  const pageSize = 50;
  const sourceLabels = { strategy: m.strategy, backtest: m.backtest, trial: m.deploy_trial };
  const areas = { config: m.config, data: m.data, account: m.account };
  const checkLabels = { pass: m.deploy_pass, warn: m.deploy_warn, fail: m.deploy_fail };
  const checkStyles = { pass: 'border-success', warn: 'border-warning', fail: 'border-error' };
  const checkMessages: Record<string, () => string> = {
    deploy_configuration: m.deploy_configuration,
    deploy_dashboard_port: m.deploy_dashboard_port,
    deploy_paper_execution: m.deploy_paper_execution,
    deploy_database: m.deploy_database,
    deploy_market_symbols: m.deploy_market_symbols,
    deploy_paper_hub: m.deploy_paper_hub,
    deploy_hub_quote: m.deploy_hub_quote,
    deploy_current_binary: m.deploy_current_binary,
    deploy_live_environment: m.deploy_live_environment,
    deploy_live_execution: m.deploy_live_execution,
    deploy_target_credentials: m.deploy_target_credentials,
    deploy_live_feed_review: m.deploy_live_feed_review,
    deploy_live_permission_review: m.deploy_live_permission_review,
    deploy_live_audit_review: m.deploy_live_audit_review,
  };
  const errorMessages: Record<string, () => string> = {
    deploy_local_auth_required: m.deploy_local_auth_required,
    deploy_preflight_required: m.deploy_preflight_required,
    deploy_revision_changed: m.deploy_revision_changed,
    deploy_revision_unavailable: m.deploy_revision_unavailable,
    deploy_preflight_changed: m.deploy_preflight_changed,
    deploy_start_unavailable: m.deploy_start_unavailable,
    deploy_stop_unavailable: m.deploy_stop_unavailable,
    deploy_source_unavailable: m.deploy_source_unavailable,
    deploy_paper_account_required: m.deploy_paper_account_required,
    deploy_live_account_required: m.deploy_live_account_required,
  };
  const runLabels = {
    starting: m.deploy_starting, running: m.running, stopping: m.deploy_stopping,
    stopped: m.deploy_stopped, exited: m.deploy_exited, failed: m.deploy_fail
  };

  let options = $state<Options>();
  let optionsError = $state('');
  let loadingOptions = $state(true);
  let source = $state<Source>('strategy');
  let strategy = $state('');
  let backtestId = $state<number>();
  let optimizationId = $state<number>();
  let trial = $state('');
  let account = $state('');
  let port = $state<number | undefined>(18081);
  let backtests = $state<BtTask[]>([]);
  let backtestCursor = $state<number>();
  let optimizations = $state<Task[]>([]);
  let trials = $state<Trial[]>([]);
  let sourceError = $state('');
  let loadingSource = $state(false);
  let trialError = $state('');
  let loadingTrials = $state(false);
  let loadedBacktests = false;
  let loadedOptimizations = false;

  const request = $derived(previewRequest(source, {
    strategy: options?.strategies.includes(strategy) ? strategy : '',
    revision: options?.revision,
    taskId: source === 'backtest' ? backtestId : optimizationId,
    trial: trials.some(item => item.id === trial) ? trial : ''
  }, options?.paper_accounts.includes(account) ? account : '', port));
  const requestKey = $derived(JSON.stringify(request));
  let paperResult = $state<{ key: string; data: Preview }>();
  const preview = $derived(paperResult?.key === requestKey ? paperResult?.data : undefined);
  let workingPaper = $state(false);
  let paperError = $state('');

  let liveAccount = $state('');
  let env = $state<Environment>('prod');
  let liveResult = $state<LivePreview>();
  let workingLive = $state(false);
  let liveError = $state('');

  let runs = $state<Run[]>([]);
  let run = $state<Run>();
  let runId = $state('');
  let runsError = $state('');
  let runError = $state('');
  let loadingRuns = $state(true);
  let action = $state<'start' | 'stop'>();
  let actionError = $state('');
  let refreshing = false;
  let runRequest = 0;
  let mounted = false;
  const dashHref = $derived(dashboardHref(run?.dash_url));

  function errorText(result: ApiResult) {
    const code = result.msg?.match(/\bdeploy_[a-z_]+\b/)?.[0];
    return (code && Object.hasOwn(errorMessages, code) ? errorMessages[code]() : result.msg) || m.deploy_request_failed();
  }

  onMount(() => {
    mounted = true;
    const params = page.url.searchParams;
    const preset = preselection(params);
    source = preset.source;
    strategy = preset.strategy;
    backtestId = source === 'backtest' ? preset.taskId : undefined;
    optimizationId = source === 'trial' ? preset.taskId : undefined;
    trial = preset.trial;
    runId = params.get('run') ?? '';
    void loadOptions();
    void loadSource();
    void loadRuns(true);
    if (runId) void loadRun(runId);
    const timer = setInterval(() => {
      if (runId && !action && (!run || isActive(run.status) || runError)) void loadRun(runId);
    }, 2000);
    return () => {
      mounted = false;
      clearInterval(timer);
    };
  });

  async function loadOptions() {
    loadingOptions = true;
    optionsError = '';
    const result = await getApi(`${api}/options`);
    loadingOptions = false;
    if (result.code !== 200 || !result.data) {
      optionsError = errorText(result);
      return;
    }
    options = result.data;
    if (options?.paper_accounts.length === 1) account = options.paper_accounts[0];
    if (options?.live_accounts.length === 1) liveAccount = options.live_accounts[0];
  }

  async function loadSource(older = false) {
    const selected = source;
    if (selected === 'strategy' || (selected === 'backtest' && loadedBacktests && !older) ||
      (selected === 'trial' && loadedOptimizations)) return;
    loadingSource = true;
    sourceError = '';
    if (selected === 'backtest') {
      const result = await getApi('/dev/bt_tasks', {
        mode: 'backtest', limit: pageSize, maxId: older ? backtestCursor : undefined
      });
      if (result.code === 200 && Array.isArray(result.data)) {
        const tasks: BtTask[] = result.data;
        backtestCursor = tasks.length === pageSize ? tasks.at(-1)?.id : undefined;
        backtests = [...backtests, ...tasks.filter(task => task.status === 3)];
        loadedBacktests = true;
      } else sourceError = errorText(result);
    } else {
      const result = await listTasks();
      if (result.code === 200 && Array.isArray(result.data)) {
        optimizations = result.data.filter(task => task.status === 3);
        loadedOptimizations = true;
      } else sourceError = errorText(result);
    }
    loadingSource = false;
  }

  $effect(() => {
    const id = source === 'trial' ? optimizationId : undefined;
    trials = [];
    trialError = '';
    loadingTrials = false;
    if (!id) return;
    let current = true;
    void loadTrials(id, () => current);
    return () => { current = false; };
  });

  async function loadTrials(id: number, current = () => source === 'trial' && optimizationId === id) {
    loadingTrials = true;
    trialError = '';
    const result = await getTrials(id);
    if (!current()) return;
    const items = result.data?.trials;
    if (result.code === 200 && Array.isArray(items)) trials = items.filter(item => item.status === 'ok');
    else trialError = errorText(result);
    loadingTrials = false;
  }

  function clearPaper() {
    paperResult = undefined;
    paperError = '';
    clearLive();
  }

  function clearLive() {
    liveResult = undefined;
    liveError = '';
  }

  async function makePreview(event: SubmitEvent) {
    event.preventDefault();
    if (!request || workingPaper || action || workingLive) return;
    const key = requestKey;
    clearPaper();
    workingPaper = true;
    const result = await postApi(`${api}/preview`, request);
    workingPaper = false;
    if (key !== requestKey) return;
    if (result.code === 200 && result.data) paperResult = { key, data: result.data };
    else paperError = errorText(result);
  }

  async function makeLivePreview(event: SubmitEvent) {
    event.preventDefault();
    if (!preview || !liveAccount || workingLive) return;
    const id = preview.id;
    clearLive();
    workingLive = true;
    const result = await postApi(`${api}/live-preview`, { id, account: liveAccount, env });
    workingLive = false;
    if (preview?.id !== id) return;
    if (result.code === 200 && result.data) liveResult = result.data;
    else liveError = errorText(result);
  }

  async function loadRuns(selectDefault = false) {
    loadingRuns = true;
    runsError = '';
    const result = await getApi(`${api}/runs`);
    if (!mounted) return;
    loadingRuns = false;
    if (result.code !== 200 || !Array.isArray(result.data)) {
      runsError = errorText(result);
      return;
    }
    runs = result.data;
    if (selectDefault && !runId) {
      const first = runs.find(item => isActive(item.status)) ?? runs[0];
      if (first) selectRun(first.id);
    }
  }

  function selectRun(id: string) {
    if (id !== runId) run = runs.find(item => item.id === id);
    runId = id;
    runError = '';
    actionError = '';
    void loadRun(id, true);
  }

  async function loadRun(id: string, force = false) {
    if (!id || (refreshing && !force)) return;
    const pending = ++runRequest;
    refreshing = true;
    const result = await getApi(`${api}/run`, { id });
    if (!mounted || pending !== runRequest || runId !== id) return;
    refreshing = false;
    if (result.code !== 200 || !result.data) {
      runError = errorText(result);
      return;
    }
    runError = '';
    updateRun(result.data);
  }

  function updateRun(latest: Run) {
    run = latest;
    runs = runs.some(item => item.id === latest.id)
      ? runs.map(item => item.id === latest.id ? latest : item)
      : [latest, ...runs];
  }

  async function changeRun(kind: 'start' | 'stop') {
    const id = kind === 'start' ? (preview?.can_start ? preview.id : undefined) : (run && canStop(run.status) ? run.id : undefined);
    if (!id || action) return;
    action = kind;
    actionError = '';
    ++runRequest;
    refreshing = false;
    const result = await postApi(`${api}/${kind}`, { id });
    if (!mounted) return;
    action = undefined;
    if (result.code !== 200) {
      actionError = errorText(result);
      if (kind === 'stop') void loadRun(id, true);
      return;
    }
    if (kind === 'start') startedPreview = id;
    selectRun(result.data?.id || id);
    if (result.data?.status) updateRun(result.data);
  }

  let startedPreview = $state('');
</script>

{#snippet checks(items: Check[])}
  <ul class="divide-y divide-base-300 border-y border-base-300">
    {#each items as check}
      <li class="grid grid-cols-[minmax(0,1fr)_auto] items-center gap-3 py-2 text-sm">
        <span class="min-w-0 wrap-anywhere">
          <span class="me-2 text-base-content/75">{areas[check.area]()}</span>
          {#if Object.hasOwn(checkMessages, check.code)}
            {checkMessages[check.code]()}
          {:else}
            <code>{check.code}</code>
          {/if}
        </span>
        <span class="badge badge-outline text-base-content {checkStyles[check.status]}">{checkLabels[check.status]()}</span>
      </li>
    {:else}
      <li class="py-2 text-sm">{m.deploy_no_checks()}</li>
    {/each}
  </ul>
{/snippet}

<main class="mx-auto w-full max-w-6xl flex-1 px-4 py-6 sm:px-6">
  <h1 class="mb-5 text-2xl font-bold">{m.deploy_title()}</h1>
  <div class="grid items-start gap-8 lg:grid-cols-[minmax(0,1fr)_minmax(0,2fr)]">
    <section class="min-w-0 space-y-4" aria-labelledby="paper-title">
      <h2 id="paper-title" class="text-lg font-semibold">{m.deploy_paper()}</h2>
      {#if loadingOptions}
        <p role="status">{m.loading()}</p>
      {:else if optionsError}
        <p class="text-error wrap-anywhere" role="alert">{optionsError}</p>
        <button class="btn btn-sm" onclick={loadOptions}>{m.refresh()}</button>
      {:else if options}
        <form class="space-y-3" onsubmit={makePreview}>
          <fieldset class="grid min-w-0 gap-3" disabled={workingPaper || workingLive || action === 'start'}>
            <label class="grid min-w-0 gap-1 text-sm">
              {m.deploy_source()}
              <select class="select w-full" value={source} disabled={loadingSource}
                onchange={event => { source = event.currentTarget.value as Source; clearPaper(); sourceError = ''; void loadSource(); }}>
                {#each Object.entries(sourceLabels) as [value, label] (value)}
                  <option {value}>{label()}</option>
                {/each}
              </select>
            </label>
            {#if source === 'strategy'}
              <label class="grid min-w-0 gap-1 text-sm">
                {m.strategy()}
                <select class="select w-full" bind:value={strategy} onchange={clearPaper} required>
                  <option value="">{m.deploy_choose()}</option>
                  {#each options.strategies as name (name)}<option value={name}>{name}</option>{/each}
                </select>
              </label>
              {#if !options.strategies.length}<p class="text-sm">{m.deploy_no_strategies()}</p>{/if}
              {#if options.revision}<p class="text-sm wrap-anywhere">{m.deploy_revision()} <code>{options.revision}</code></p>{/if}
            {:else}
              {#if loadingSource}<p role="status">{m.loading()}</p>{/if}
              {#if sourceError}
                <p class="text-error wrap-anywhere" role="alert">{sourceError}</p>
                <button type="button" class="btn btn-sm justify-self-start" onclick={() => loadSource(source === 'backtest' && !!backtestCursor)}>{m.refresh()}</button>
              {/if}
              {#if source === 'backtest'}
                <label class="grid min-w-0 gap-1 text-sm">
                  {m.backtest()}
                  <select class="select w-full" bind:value={backtestId} onchange={clearPaper} required>
                    <option value={undefined}>{m.deploy_choose()}</option>
                    {#if backtestId && !backtests.some(task => task.id === backtestId)}
                      <option value={backtestId}>#{backtestId}</option>
                    {/if}
                    {#each backtests as task (task.id)}<option value={task.id}>#{task.id} · {task.strats}</option>{/each}
                  </select>
                </label>
                {#if !loadingSource && !sourceError && !backtests.length && !backtestId}
                  <p class="text-sm">{m.deploy_no_backtests()}</p>
                {/if}
                {#if backtestCursor && !sourceError}
                  <button type="button" class="btn btn-sm justify-self-start" disabled={loadingSource} onclick={() => loadSource(true)}>{m.deploy_older()}</button>
                {/if}
              {:else}
                <label class="grid min-w-0 gap-1 text-sm">
                  {m.optimize()}
                  <select class="select w-full" bind:value={optimizationId} onchange={() => { trial = ''; clearPaper(); }} required>
                    <option value={undefined}>{m.deploy_choose()}</option>
                    {#if optimizationId && !optimizations.some(task => task.id === optimizationId)}
                      <option value={optimizationId}>#{optimizationId}</option>
                    {/if}
                    {#each optimizations as task (task.id)}<option value={task.id}>#{task.id} · {task.strategy}</option>{/each}
                  </select>
                </label>
                {#if !loadingSource && !sourceError && !optimizations.length && !optimizationId}
                  <p class="text-sm">{m.deploy_no_optimizations()}</p>
                {/if}
                {#if optimizationId}
                  <label class="grid min-w-0 gap-1 text-sm">
                    {m.deploy_trial()}
                    <select class="select w-full" bind:value={trial} onchange={clearPaper} disabled={loadingTrials} required>
                      <option value="">{m.deploy_choose()}</option>
                      {#each trials as item (item.id)}<option value={item.id}>{item.id} · {item.group}</option>{/each}
                    </select>
                  </label>
                  {#if loadingTrials}
                    <p role="status">{m.loading()}</p>
                  {:else if trialError}
                    <p class="text-error wrap-anywhere" role="alert">{trialError}</p>
                    <button type="button" class="btn btn-sm justify-self-start" onclick={() => optimizationId && loadTrials(optimizationId)}>{m.refresh()}</button>
                  {:else if !trials.length}
                    <p class="text-sm">{m.deploy_no_trials()}</p>
                  {/if}
                {/if}
              {/if}
            {/if}
            <label class="grid min-w-0 gap-1 text-sm">
              {m.account()}
              <select class="select w-full" bind:value={account} onchange={clearPaper} required>
                <option value="">{m.deploy_choose()}</option>
                {#each options.paper_accounts as name (name)}<option value={name}>{name}</option>{/each}
              </select>
            </label>
            {#if !options.paper_accounts.length}
              <p class="text-sm">{m.deploy_no_paper_accounts()} {m.deploy_paper_account_required()}</p>
            {/if}
            <label class="grid gap-1 text-sm">
              {m.deploy_port()}
              <input class="input w-full" type="number" min="1024" max="65535" bind:value={port} oninput={clearPaper} required />
              <span>{m.deploy_port_range()}</span>
            </label>
            <button class="btn btn-primary justify-self-start" type="submit" disabled={!request}>
              {workingPaper ? m.loading() : m.deploy_review_paper()}
            </button>
          </fieldset>
        </form>
        {#if paperError}<p class="text-error wrap-anywhere" role="alert">{paperError}</p>{/if}
      {/if}
    </section>

    <div class="min-w-0 space-y-7">
      <section class="min-w-0 space-y-3 border-b border-base-300 pb-6" aria-labelledby="preview-title" aria-busy={workingPaper}>
        <h2 id="preview-title" class="text-lg font-semibold">{m.deploy_preflight()}</h2>
        {#if preview}
          {@render checks(preview.checks)}
          {#if preview.config}
            <details class="min-w-0 rounded-box bg-base-200 px-3 py-2">
              <summary class="cursor-pointer font-medium">{m.deploy_generated_config()}</summary>
              <pre class="mt-2 max-h-64 overflow-auto text-xs" tabindex="0" aria-label={m.deploy_generated_config()}>{preview.config}</pre>
            </details>
          {/if}
          {#if !preview.can_start}
            <p class="text-sm">{m.deploy_blocked()}</p>
          {:else if startedPreview === preview.id}
            <p class="text-sm">{m.deploy_submitted()}</p>
          {:else}
            <button class="btn btn-primary" disabled={!!action || workingPaper || workingLive} onclick={() => changeRun('start')}>
              {action === 'start' ? m.deploy_starting() : m.deploy_start()}
            </button>
          {/if}
        {:else}
          <p class="text-sm" role="status">{workingPaper ? m.loading() : m.deploy_no_preview()}</p>
        {/if}
      </section>

      <section class="min-w-0 space-y-3 border-b border-base-300 pb-6" aria-labelledby="runs-title">
        <div class="flex flex-wrap items-center justify-between gap-2">
          <h2 id="runs-title" class="text-lg font-semibold">{m.deploy_runs()}</h2>
          <button class="btn btn-sm btn-outline" disabled={loadingRuns || !!action} onclick={() => {
            void loadRuns(true);
            if (runId) void loadRun(runId, true);
          }}>{m.refresh()}</button>
        </div>
        {#if runsError}<p class="text-error wrap-anywhere" role="alert">{runsError}</p>{/if}
        {#if actionError}<p class="text-error wrap-anywhere" role="alert">{actionError}</p>{/if}
        {#if runError}<p class="text-error wrap-anywhere" role="alert">{runError}</p>{/if}
        {#if runs.length || runId}
          <label class="grid min-w-0 gap-1 text-sm">
            {m.deploy_run()}
            <select class="select w-full" value={runId} disabled={!!action} onchange={event => selectRun(event.currentTarget.value)}>
              {#if runId && !runs.some(item => item.id === runId)}<option value={runId}>{runId}</option>{/if}
              {#each runs as item (item.id)}
                <option value={item.id}>{item.account} · {runLabels[item.status]()} · {item.id}</option>
              {/each}
            </select>
          </label>
        {:else if loadingRuns}
          <p class="text-sm" role="status">{m.loading()}</p>
        {:else if !runsError}
          <p class="text-sm">{m.deploy_no_runs()}</p>
        {/if}
        {#if run}
          <div class="flex flex-wrap items-center gap-2">
            <span class="badge badge-outline" role="status">{runLabels[run.status]()}</span>
            {#if run.exit_code != null}<span class="text-sm">{m.deploy_exit_code({ code: run.exit_code })}</span>{/if}
            {#if canStop(run.status)}
              <button class="btn btn-sm btn-error btn-outline" disabled={!!action} onclick={() => changeRun('stop')}>
                {action === 'stop' ? m.deploy_stopping() : m.deploy_stop()}
              </button>
            {/if}
            {#if dashHref}<a class="btn btn-sm btn-outline" href={dashHref} target="_blank" rel="noopener noreferrer">{m.dashboard()}</a>{/if}
          </div>
          {#if run.error}<p class="text-error wrap-anywhere" role="alert">{run.error}</p>{/if}
          {#if run.lifecycle?.current?.events?.length}
            <details class="rounded-box bg-base-200 px-3 py-2" open>
              <summary class="cursor-pointer font-medium">{m.deploy_lifecycle()}</summary>
              <ul class="mt-2 space-y-1 text-sm">
                {#each run.lifecycle.current.events as event}
                  <li class="flex flex-wrap gap-x-2 wrap-anywhere">
                    <span>{event.kind} · {event.result}</span>
                    {#if event.at_ms}<time>{new Date(event.at_ms).toLocaleString(getLocale())}</time>{/if}
                  </li>
                {/each}
              </ul>
            </details>
          {/if}
          <div class="space-y-2">
            <h3 class="font-medium">{m.logs()}</h3>
            {#if run.log}
              <pre class="max-h-72 overflow-auto rounded-box bg-base-200 p-3 text-xs" tabindex="0" aria-label={m.logs()}>{run.log}</pre>
            {:else}
              <p class="text-sm">{m.deploy_no_logs()}</p>
            {/if}
          </div>
        {:else if runId && !runError}
          <p class="text-sm" role="status">{m.loading()}</p>
        {/if}
      </section>

      <section class="min-w-0 space-y-3" aria-labelledby="live-title" aria-busy={workingLive}>
        <h2 id="live-title" class="text-lg font-semibold">{m.deploy_live()}</h2>
        {#if options && !options.live_accounts.length}
          <p class="text-sm">{m.deploy_no_live_accounts()}</p>
        {:else if !preview}
          <p class="text-sm">{m.deploy_live_needs_preview()}</p>
        {:else if options}
          <form onsubmit={makeLivePreview}>
            <fieldset class="grid min-w-0 gap-3 sm:grid-cols-2" disabled={workingLive}>
              <label class="grid min-w-0 gap-1 text-sm">
                {m.account()}
                <select class="select w-full" bind:value={liveAccount} onchange={clearLive} required>
                  <option value="">{m.deploy_choose()}</option>
                  {#each options.live_accounts as name (name)}<option value={name}>{name}</option>{/each}
                </select>
              </label>
              <label class="grid min-w-0 gap-1 text-sm">
                {m.exec_environment()}
                <select class="select w-full" bind:value={env} onchange={clearLive}>
                  <option value="prod">{m.deploy_prod()}</option>
                  <option value="test">{m.deploy_test()}</option>
                </select>
              </label>
              <button class="btn btn-outline justify-self-start" type="submit" disabled={!liveAccount}>
                {workingLive ? m.loading() : m.deploy_review_live()}
              </button>
            </fieldset>
          </form>
          {#if liveError}<p class="text-error wrap-anywhere" role="alert">{liveError}</p>{/if}
          {#if liveResult}
            {@render checks(liveResult.checks)}
            <h3 class="font-medium">{m.deploy_config_diff()}</h3>
            {#if liveResult.diff}
              <pre class="max-h-64 overflow-auto rounded-box bg-base-200 p-3 text-xs" tabindex="0" aria-label={m.deploy_config_diff()}>{liveResult.diff}</pre>
            {:else}
              <p class="text-sm">{m.deploy_no_diff()}</p>
            {/if}
          {/if}
        {/if}
      </section>
    </div>
  </div>

  <details class="mt-8 border-t border-base-300 pt-4">
    <summary class="cursor-pointer font-medium">{m.deploy_manual()}</summary>
  <div class="w-full py-4">
    <div class="steps-container relative flex flex-col gap-4">
      <!-- 垂直连接线 -->
      <div class="absolute left-[1rem] top-[40px] bottom-[40px] w-[0.5rem] bg-base-300"></div>

      <!-- Download bin -->
      <div class="step-item flex items-start relative">
        <div class="step-circle-container flex-none relative">
          <div class="step-circle w-10 h-10 rounded-full bg-primary flex items-center justify-center text-primary-content font-bold">
            1
          </div>
        </div>
        <div class="step-content flex min-w-0 flex-1 flex-col gap-2 pl-3 sm:flex-row sm:gap-4">
          <h3 class="step-title text-xl font-bold w-[13rem]">{m.compile()}</h3>
          <div class="content-block flex-1 p-6 bg-base-200 rounded-lg">
            <p>{m.trade_compile()}</p>
            <a href={localizeHref("/setting?tab=build")} class="btn btn-primary mt-2 btn-outline btn-sm">
              {m.go_compile()}
            </a>
          </div>
        </div>
      </div>

      <!-- DataBase -->
      <div class="step-item flex items-start relative">
        <div class="step-circle-container flex-none relative">
          <div class="step-circle w-10 h-10 rounded-full bg-primary flex items-center justify-center text-primary-content font-bold">
            2
          </div>
        </div>
        <div class="step-content flex min-w-0 flex-1 flex-col gap-2 pl-3 sm:flex-row sm:gap-4">
          <h3 class="step-title text-xl font-bold w-[13rem]">{m.database()}</h3>
          <div class="content-block flex-1 p-6 bg-base-200 rounded-lg">
            <p>{m.database_desc()}</p>
            <a href="https://questdb.io/docs/" class="btn btn-primary mt-2 btn-outline btn-sm">{m.document()}</a>
          </div>
        </div>
      </div>

      <!-- Edit Config -->
      <div class="step-item flex items-start relative">
        <div class="step-circle-container flex-none relative">
          <div class="step-circle w-10 h-10 rounded-full bg-primary flex items-center justify-center text-primary-content font-bold">
            3
          </div>
        </div>
        <div class="step-content flex min-w-0 flex-1 flex-col gap-2 pl-3 sm:flex-row sm:gap-4">
          <h3 class="step-title text-xl font-bold w-[13rem]">{m.edit_config()}</h3>
          <div class="content-block flex-1 p-6 bg-base-200 rounded-lg">
            <p>{m.trade_edit_config_desc()}</p>
            <a href="https://docs.banbot.site/{getLocale()}/guide/configuration.html" target="_blank" class="btn btn-primary mt-2 btn-outline btn-sm">{m.document()}</a>
          </div>
        </div>
      </div>

      <!-- Run Spider & Trader -->
      <div class="step-item flex items-start relative">
        <div class="step-circle-container flex-none relative">
          <div class="step-circle w-10 h-10 rounded-full bg-primary flex items-center justify-center text-primary-content font-bold">
            4
          </div>
        </div>
        <div class="step-content flex min-w-0 flex-1 flex-col gap-2 pl-3 sm:flex-row sm:gap-4">
          <h3 class="step-title text-xl font-bold w-[13rem]">{m.run_banbot()}</h3>
          <div class="content-block flex-1 p-6 bg-base-200 rounded-lg">
            <p>{m.run_banbot_desc()}</p>
          </div>
        </div>
      </div>

      <!-- DashBoard -->
      <div class="step-item flex items-start relative">
        <div class="step-circle-container flex-none relative">
          <div class="step-circle w-10 h-10 rounded-full bg-primary flex items-center justify-center text-primary-content font-bold">
            5
          </div>
        </div>
        <div class="step-content flex min-w-0 flex-1 flex-col gap-2 pl-3 sm:flex-row sm:gap-4">
          <h3 class="step-title text-xl font-bold w-[13rem]">{m.dashboard()}</h3>
          <div class="content-block flex-1 p-6 bg-base-200 rounded-lg">
            <p>{m.dashboard_desc()}</p>
          </div>
        </div>
      </div>
    </div>
    <div class="flex mt-7 justify-center">
      <a class="link" href="https://docs.banbot.site/{getLocale()}/guide/live_trading" target="_blank">{m.document()}</a>
    </div>
  </div>
  </details>
</main>

<style>
  .step-circle-container {
    width: 40px;
    display: flex;
    justify-content: center;
  }

  .step-circle {
    z-index: 10;
  }
  .step-title{
    line-height: 2.5rem;
  }

</style>
