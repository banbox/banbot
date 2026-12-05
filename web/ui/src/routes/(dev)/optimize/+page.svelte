<script lang="ts">
  import { onMount, tick } from 'svelte';
  import { browser } from '$app/env';
  import { page as route } from '$app/state';
  import { resolve } from '$app/paths';
  import Icon from '$lib/Icon.svelte';
  import { getApi } from '$lib/netio';
  import { displayTimezone } from '$lib/stores/timezone';
  import * as m from '$lib/paraglide/messages.js';
  import { getLocale, localizeHref } from '$lib/paraglide/runtime.js';
  import { researchEvidence, researchTaskID, trialSearch, type ResearchDraftSource } from '$lib/backtest/research';
  import RunProvenance from '$lib/backtest/RunProvenance.svelte';
  import { trialWindows } from '$lib/backtest/provenance';
  import {
    cancelRun, getOptions, getStrategies, getTrialDetail, getTrials, listTasks, submitRun,
    type Metric, type Metrics, type Parameter, type Request, type Results, type Task, type Trial
  } from '$lib/optimize/api';

  let strategies = $state<string[]>([]);
  let samplers = $state<string[]>([]);
  let pickers = $state<string[]>([]);
  let strategy = $state('');
  let sampler = $state('bayes');
  let picker = $state('good3');
  let rounds = $state(30);
  let concurrency = $state(1);
  let rolling = $state(false);
  let review = $state('3y');
  let run = $state('6M');
  let configText = $state('');
  const draftRequest = $derived(browser ? route.url.searchParams.get('from_backtest') : null);
  let previousDraftRequest: string | null = null;
  let draftSource = $state<ResearchDraftSource>();
  let draftError = $state('');
  const draftLoading = $derived(draftRequest !== null && !draftSource && !draftError);
  const draftReady = $derived(draftRequest === null ||
    (draftSource?.task_id === researchTaskID(draftRequest) && configText.trim() !== ''));
  let nextParameter = 0;
  let parameters = $state<{ id: number; name: string; min: string; max: string; values: string }[]>([]);
  let tasks = $state<Task[]>([]);
  let result = $state<Results | null>(null);
  let activeID = $state<number>();
  let selected = $state<Trial>();
  let detail = $state<Record<string, unknown>>();
  let detailElement = $state<HTMLElement>();
  let detailError = $state('');
  let error = $state('');
  let taskError = $state('');
  let submitting = $state(false);
  let cancelling = $state(false);
  let loading = $state(true);
  let polling = false;
  let group = $state('');
  let windowStart = $state('');
  let status = $state('');
  let sort = $state<'score' | Metric>('score');
  let metric = $state<Metric>('return');
  let page = $state(0);
  let xChoice = $state('');
  let yChoice = $state('');
  let fixed = $state<Record<string, string>>({});
  const pageSize = 40;
  const heatPageSize = 20;
  let xPage = $state(0);
  let yPage = $state(0);

  const groups = $derived([...new Set(result?.trials.map((trial) => trial.group))]);
  const selectedWindows = $derived(selected && result ? trialWindows(selected, result.windows) : {});
  const windows = $derived([...new Set(result?.trials.map((trial) => trial.start_ms))].sort((a, b) => a - b));
  const windowTrials = $derived((result?.trials ?? []).filter((trial) =>
    !windowStart || trial.start_ms === Number(windowStart)
  ));
  const filtered = $derived(windowTrials.filter((trial) =>
    (!group || trial.group === group) && (!status || trial.status === status)
  ).toSorted((a, b) => {
    const value = (trial: Trial) => sort === 'score' ? trial.score : trial.metrics?.[sort];
    if (sort === 'drawdown') return (value(a) ?? Infinity) - (value(b) ?? Infinity);
    return (value(b) ?? -Infinity) - (value(a) ?? -Infinity);
  }));
  const heatGroup = $derived(group || groups[0]);
  const heatWindow = $derived(windowStart || String(windows[0]));
  const heatTrials = $derived(windowTrials.filter((trial) =>
    trial.group === heatGroup && trial.start_ms === Number(heatWindow)
  ));
  const dimensions = $derived([...new Set(heatTrials.flatMap((trial) => Object.keys(trial.params)))].sort());
  const xAxis = $derived(dimensions.includes(xChoice) ? xChoice : dimensions[0]);
  const yAxis = $derived(dimensions.includes(yChoice) && yChoice !== xAxis
    ? yChoice : dimensions.find((name) => name !== xAxis));
  const remaining = $derived(dimensions.filter((name) => name !== xAxis && name !== yAxis));
  const values = $derived(Object.fromEntries(dimensions.map((name) => [
    name, [...new Set(heatTrials.flatMap((row) => row.params[name] === undefined ? [] : [row.params[name]]))].sort((a, b) => a - b)
  ])));
  const cells = $derived.by(() => {
    const result = new Map<string, Trial>();
    if (!xAxis || !yAxis) return result;
    for (const trial of heatTrials) {
      if (!remaining.every((name) => trial.params[name] === Number(fixed[name] ?? values[name][0]))) continue;
      if (trial.params[xAxis] === undefined || trial.params[yAxis] === undefined) continue;
      const key = `${trial.params[xAxis]} / ${trial.params[yAxis]}`;
      const current = result.get(key);
      if (!current || (trial.score ?? -Infinity) > (current.score ?? -Infinity)) result.set(key, trial);
    }
    return result;
  });
  const heatRange = $derived.by(() => {
    let min = Infinity;
    let max = -Infinity;
    for (const trial of cells.values()) {
      const value = trial.metrics?.[metric];
      if (trial.status !== 'ok' || value == null) continue;
      min = Math.min(min, value);
      max = Math.max(max, value);
    }
    return { min, max };
  });

  const taskStatus = (code: number) => [m.opt_queued, m.opt_running, m.opt_done, m.opt_failed, m.opt_cancelled, m.task_interrupted][code - 1]?.() ?? '';
  const trialStatus = (status: Trial['status']) => ({ ok: m.opt_ok, failed: m.opt_failed, insufficient: m.opt_insufficient })[status]();
  const metricLabels = { return: m.opt_return, drawdown: m.opt_drawdown, orders: m.opt_orders, sharpe: m.opt_sharpe };
  const metrics: Metric[] = ['return', 'drawdown', 'orders', 'sharpe'];
  const number = (value: number | null | undefined, digits = 2) => value == null ? '—' :
    new Intl.NumberFormat(getLocale(), { maximumFractionDigits: digits }).format(value);
  const date = (ms: number) => new Intl.DateTimeFormat(getLocale(), {
    dateStyle: 'medium', timeStyle: 'short', timeZone: $displayTimezone
  }).format(ms);
  const params = (entries: Record<string, number>) => Object.entries(entries).sort(([a], [b]) => a.localeCompare(b))
    .map(([name, value]) => `${name}=${number(value, 8)}`).join(', ');

  onMount(() => {
    let mounted = true;
    void Promise.all([getOptions(), getStrategies()]).then(([options, names]) => {
      if (!mounted) return;
      if (options.data) ({ samplers, pickers } = options.data);
      if (names.data) strategies = names.data;
      if (options.code !== 200) error = options.msg ?? '';
      else if (names.code !== 200) error = names.msg ?? '';
    });
    void refresh();
    const timer = setInterval(() => void refresh(), 1500);
    return () => { mounted = false; clearInterval(timer); };
  });

  $effect(() => {
    const id = Number(route.url.searchParams.get('id'));
    if (Number.isSafeInteger(id) && id > 0) void selectTask(id);
  });

  $effect(() => {
    const request = draftRequest;
    if (previousDraftRequest !== null || request !== null) configText = '';
    previousDraftRequest = request;
    draftSource = undefined;
    draftError = '';
    if (request === null) return;
    const id = researchTaskID(request);
    if (id === null) {
      draftError = m.bt_request_failed();
      return;
    }
    strategy = '';
    let current = true;
    void getApi('/dev/bt_optimize_draft', { task_id: id }).then((response) => {
      if (!current) return;
      if (response.code !== 200 || response.data?.source?.task_id !== id || !response.data.config) {
        draftError = response.msg || m.bt_request_failed();
        return;
      }
      configText = response.data.config;
      draftSource = response.data.source;
    });
    return () => { current = false; };
  });

  async function refresh() {
    if (polling) return;
    polling = true;
    try {
      const response = await listTasks();
      loading = false;
      if (response.code !== 200 || !response.data) {
        taskError = response.msg ?? '';
        return;
      }
      tasks = response.data;
      if (!activeID && tasks.length) await selectTask(tasks[0].id);
      else if (activeID && (!result || result.task.status <= 2)) await loadTask(activeID);
    } finally {
      polling = false;
    }
  }

  async function loadTask(id: number) {
    const response = await getTrials(id);
    if (activeID !== id) return;
    if (response.code === 200 && response.data) result = response.data;
    taskError = response.code === 200 ? '' : response.msg ?? '';
  }

  async function selectTask(id: number) {
    activeID = id;
    result = null;
    selected = undefined;
    group = windowStart = status = xChoice = yChoice = '';
    resetFilters();
    await loadTask(id);
  }

  function resetFilters() {
    fixed = {};
    page = xPage = yPage = 0;
  }

  async function submit(event: SubmitEvent) {
    event.preventDefault();
    if (submitting || !draftReady) return;
    error = '';
    const entries: [string, Parameter][] = [];
    for (const row of parameters) {
      const name = row.name.trim();
      const raw = sampler === 'grid' ? row.values.split(',') : [row.min, row.max];
      const numbers = raw.map(Number);
      if (!name || entries.some(([key]) => key === name) || raw.some((value) => !value.trim()) || numbers.some((value) => !Number.isFinite(value))) {
        error = m.opt_invalid_param();
        return;
      }
      entries.push([name, sampler === 'grid' ? { values: numbers } : { min: numbers[0], max: numbers[1] }]);
    }
    const request: Request = {
      strategy, sampler, picker, rounds, concurrency,
      review_period: rolling ? review.trim() : '', run_period: rolling ? run.trim() : '',
      parameters: Object.fromEntries(entries)
    };
    if (configText.trim()) {
      request.configs = { '@config.yml': configText };
      request.paths = ['@config.yml'];
    }
    if (draftRequest !== null) request.source_task_id = draftSource?.task_id;
    submitting = true;
    const response = await submitRun(request);
    submitting = false;
    if (response.code === 200 && response.data) {
      await selectTask(response.data.task_id);
      await refresh();
    } else error = response.msg ?? '';
  }

  async function cancel(id: number) {
    cancelling = true;
    const response = await cancelRun(id);
    cancelling = false;
    if (response.code === 200) await loadTask(id);
    else taskError = response.msg ?? '';
  }

  async function openTrial(trial: Trial) {
    if (!activeID) return;
    const id = activeID;
    selected = trial;
    detail = undefined;
    detailError = '';
    await tick();
    detailElement?.focus();
    if (trial.status === 'failed') return;
    const response = await getTrialDetail(id, trial.id);
    if (activeID !== id || selected?.id !== trial.id) return;
    if (response.code === 200) detail = response.data;
    else detailError = response.msg ?? '';
  }

  const trialHref = (trial: Trial) => localizeHref(`/backtest/item?${trialSearch(activeID ?? '', trial.id)}`);

  function heatStyle(trial: Trial) {
    const value = trial.metrics?.[metric];
    if (value == null || trial.status !== 'ok') return '';
    const { min, max } = heatRange;
    const fraction = min === max ? 0.5 : (value - min) / (max - min);
    const intensity = metric === 'drawdown' ? 1 - fraction : fraction;
    return `background: color-mix(in oklch, var(--color-primary) ${Math.round(10 + 31 * intensity)}%, var(--color-base-100))`;
  }
</script>

<svelte:head><title>{m.opt_workbench()} | BanBot</title></svelte:head>

{#snippet metricSummary(summary: Metrics)}
  <dl class="flex flex-wrap gap-x-6 gap-y-2 tabular-nums">
    {#each metrics as key}
      <div><dt class="text-xs opacity-75">{metricLabels[key]()}</dt><dd>{number(summary[key])}</dd></div>
    {/each}
  </dl>
{/snippet}

<main class="mx-auto w-full max-w-screen-2xl px-4 py-6 lg:px-8">
  <h1 class="mb-5 text-2xl font-semibold">{m.opt_workbench()}</h1>
  <div class="grid min-w-0 items-start gap-7 lg:grid-cols-[minmax(16rem,21rem)_minmax(0,1fr)]">
    <form class="space-y-4 border-b border-base-300 pb-6 lg:border-b-0 lg:border-r lg:pb-0 lg:pr-6" onsubmit={submit}>
      <h2 class="text-lg font-semibold">{m.opt_new()}</h2>
      <label class="form-control block text-sm">
        <span class="mb-1 block">{m.strategy()}</span>
        <select class="select w-full" bind:value={strategy}>
          <option value="">{m.opt_all_policies()}</option>
          {#each strategies as name (name)}<option value={name}>{name}</option>{/each}
        </select>
      </label>
      <div class="grid grid-cols-2 gap-3">
        <label class="text-sm"><span class="mb-1 block">{m.opt_sampler()}</span>
          <select class="select w-full" bind:value={sampler}>
            {#each samplers as name (name)}<option value={name}>{name}</option>{/each}
          </select>
        </label>
        <label class="text-sm"><span class="mb-1 block">{m.opt_objective()}</span>
          <select class="select w-full" bind:value={picker}>
            {#each pickers as name (name)}<option value={name}>{name}</option>{/each}
          </select>
        </label>
        <label class="text-sm"><span class="mb-1 block">{m.opt_rounds()}</span>
          <input class="input w-full" type="number" min="1" max="500" bind:value={rounds} disabled={sampler === 'grid'} required />
        </label>
        <label class="text-sm"><span class="mb-1 block">{m.opt_concurrency()}</span>
          <input class="input w-full" type="number" min="1" max="4" bind:value={concurrency} required />
        </label>
      </div>
      <label class="flex items-center gap-2 text-sm"><input class="toggle toggle-sm" type="checkbox" bind:checked={rolling} />{m.opt_rolling()}</label>
      {#if rolling}
        <div class="grid grid-cols-2 gap-3">
          <label class="text-sm"><span class="mb-1 block">{m.opt_review_period()}</span><input class="input w-full" bind:value={review} required /></label>
          <label class="text-sm"><span class="mb-1 block">{m.opt_run_period()}</span><input class="input w-full" bind:value={run} required /></label>
        </div>
      {/if}
      <fieldset class="space-y-2 border-t border-base-300 pt-3">
        <legend class="pr-2 text-sm font-medium">{m.opt_parameters()}</legend>
        {#each parameters as parameter (parameter.id)}
          <div class="grid grid-cols-[minmax(0,1fr)_minmax(0,1fr)_auto] items-end gap-2">
            <label class="col-span-2 text-xs"><span class="mb-1 block">{m.opt_parameter()}</span>
              <input class="input input-sm w-full" bind:value={parameter.name} required />
            </label>
            <button class="btn btn-square btn-sm btn-ghost" type="button" aria-label={m.opt_remove()} title={m.opt_remove()}
              onclick={() => parameters = parameters.filter((row) => row.id !== parameter.id)}><Icon name="trash" class="size-4" /></button>
            {#if sampler === 'grid'}
              <label class="col-span-3 text-xs"><span class="mb-1 block">{m.opt_grid_values()}</span>
                <input class="input input-sm w-full" bind:value={parameter.values} required />
              </label>
            {:else}
              <label class="text-xs"><span class="mb-1 block">{m.opt_min()}</span><input class="input input-sm w-full" inputmode="decimal" bind:value={parameter.min} required /></label>
              <label class="text-xs"><span class="mb-1 block">{m.opt_max()}</span><input class="input input-sm w-full" inputmode="decimal" bind:value={parameter.max} required /></label>
            {/if}
          </div>
        {/each}
        <button type="button" class="btn btn-sm btn-ghost" onclick={() => parameters.push({ id: nextParameter++, name: '', min: '', max: '', values: '' })}>
          <Icon name="plus" class="size-4" />{m.opt_add_parameter()}
        </button>
      </fieldset>
      {#if draftLoading}<p role="status">{m.loading()}</p>{/if}
      {#if draftError}<p role="alert" class="break-words text-sm text-error">{draftError}</p>{/if}
      {#if draftSource}
        <section class="space-y-2 border-t border-base-300 pt-3 text-sm" aria-label={m.research_optimize_draft()}>
          <a class="link" href={localizeHref(`${resolve('/(dev)/tasks')}?id=${draftSource.task_id}`)}>{m.research_source_task({ id: String(draftSource.task_id) })}</a>
          <dl class="grid grid-cols-1 gap-2">
            <div><dt>{m.time_range()}</dt><dd>{date(draftSource.start_ms)} → {date(draftSource.end_ms)}</dd></div>
            <div><dt>{m.bt_strategy_version()}</dt><dd class="break-all">{researchEvidence(draftSource.strategy_version) || '—'}</dd></div>
            <div><dt>{m.bt_data_source()}</dt><dd class="break-all">{researchEvidence(draftSource.data_source) || '—'}</dd></div>
            {#if draftSource.config_fingerprint}
              <div><dt>{m.research_config_hash()}</dt><dd class="break-all font-mono text-xs">{draftSource.config_fingerprint}</dd></div>
            {/if}
            {#if draftSource.input_fingerprint}
              <div><dt>{m.research_input_hash()}</dt><dd class="break-all font-mono text-xs">{draftSource.input_fingerprint}</dd></div>
            {/if}
          </dl>
        </section>
      {/if}
      <details open={draftRequest !== null}>
        <summary class="cursor-pointer text-sm">{m.opt_config()}</summary>
        <textarea aria-label={m.opt_config()} class="textarea mt-2 w-full font-mono text-xs" rows="9" bind:value={configText} disabled={draftLoading}></textarea>
      </details>
      {#if error}<p role="alert" class="break-words text-sm text-error">{error}</p>{/if}
      <button class="btn btn-primary w-full" type="submit" disabled={submitting || !samplers.length || !draftReady}>{m.opt_submit()}</button>
    </form>

    <div class="min-w-0 space-y-7">
      <section class="space-y-3">
        <h2 class="text-lg font-semibold">{m.opt_tasks()}</h2>
        {#if tasks.length}
          <select aria-label={m.opt_tasks()} class="select w-full sm:max-w-sm" value={activeID}
            onchange={(event) => void selectTask(Number(event.currentTarget.value))}>
            {#each tasks as task (task.id)}
              <option value={task.id}>#{task.id} · {task.strategy} · {taskStatus(task.status)}</option>
            {/each}
          </select>
        {:else if !taskError}<p class="text-sm opacity-75">{loading ? m.opt_loading() : m.opt_empty()}</p>{/if}
        {#if taskError}<p role="alert" class="break-words text-sm text-error">{taskError}</p>{/if}
        {#if result}
          <div class="flex flex-wrap items-center gap-x-4 gap-y-2 text-sm">
            <a class="link" href={localizeHref(`${resolve('/(dev)/tasks')}?id=${result.task.id}`)}>{m.task_id()} #{result.task.id}</a>
            <span aria-live="polite" class="font-medium">{taskStatus(result.task.status)}</span>
            <time class="opacity-75" datetime={new Date(result.task.created_ms).toISOString()}>{date(result.task.created_ms)}</time>
            {#if result.task.status <= 2}
              <progress aria-label={m.opt_running()} class="progress progress-primary w-28" value={result.task.progress} max="1"></progress>
              <span class="tabular-nums">{Math.floor(result.task.progress * 100)}%</span>
              <button class="btn btn-sm btn-outline ml-auto" disabled={cancelling} onclick={() => result && void cancel(result.task.id)}>{m.opt_cancel()}</button>
            {/if}
          </div>
          {#if result.task.error}<p role="alert" class="break-words text-sm text-error">{result.task.error}</p>{/if}
        {/if}
      </section>

      {#if result}
        {#if result.windows.length}
          <section class="border-t border-base-300 pt-4">
            <h2 class="text-lg font-semibold">{m.opt_windows()}</h2>
            <p class="mb-2 text-sm">{m.u5_provenance_source()} <code>windows.jsonl</code></p>
            <div class="overflow-x-auto">
              <table class="table table-sm">
                <thead><tr><th>{m.opt_training()}</th><th>{m.opt_testing()}</th><th>{m.opt_selected()}</th><th>{m.opt_test_orders()}</th><th>{m.opt_cumulative()}</th></tr></thead>
                <tbody>
                  {#each result.windows as window (window.train_end_ms)}
                    <tr>
                      <td><button class="link link-primary text-left" onclick={() => { windowStart = String(window.train_start_ms); resetFilters(); }}>
                        {date(window.train_start_ms)}<br />{date(window.train_end_ms)}
                      </button></td>
                      <td>{date(window.train_end_ms)}<br />{date(window.test_end_ms)}</td>
                      <td>
                        {#each Object.entries(window.policies ?? {}) as [name, entries] (name)}
                          <div class="min-w-36"><span class="font-medium">{name}</span><br />{params(entries)}</div>
                        {:else}{m.opt_skipped()}{/each}
                      </td>
                      <td>{window.cumulative ? window.test_orders : '—'}</td>
                      <td>{#if window.cumulative}{@render metricSummary(window.cumulative)}{:else}—{/if}</td>
                    </tr>
                  {/each}
                </tbody>
              </table>
            </div>
          </section>
        {/if}

        <section class="border-t border-base-300 pt-4">
          <h2 class="mb-3 text-lg font-semibold">{m.opt_trials()} <span class="text-sm font-normal tabular-nums opacity-75">{result.trials.length}</span></h2>
          {#if result.trials.length}
            <div class="mb-3 flex flex-wrap gap-3">
              <label class="text-xs"><span class="mb-1 block">{m.opt_group()}</span>
                <select class="select select-sm max-w-56" bind:value={group} onchange={resetFilters}>
                  <option value="">{m.opt_all()}</option>{#each groups as name (name)}<option value={name}>{name}</option>{/each}
                </select>
              </label>
              {#if windows.length > 1}
                <label class="text-xs"><span class="mb-1 block">{m.opt_window()}</span>
                  <select class="select select-sm" bind:value={windowStart} onchange={resetFilters}>
                    <option value="">{m.opt_all()}</option>{#each windows as ms (ms)}<option value={String(ms)}>{date(ms)}</option>{/each}
                  </select>
                </label>
              {/if}
              <label class="text-xs"><span class="mb-1 block">{m.opt_status()}</span>
                <select class="select select-sm" bind:value={status} onchange={() => page = 0}>
                  <option value="">{m.opt_all()}</option>
                  {#each ['ok', 'failed', 'insufficient'] as state (state)}<option value={state}>{trialStatus(state as Trial['status'])}</option>{/each}
                </select>
              </label>
              <label class="text-xs"><span class="mb-1 block">{m.opt_sort()}</span>
                <select class="select select-sm" bind:value={sort} onchange={() => page = 0}>
                  <option value="score">{m.opt_score()}</option>{#each metrics as key}<option value={key}>{metricLabels[key]()}</option>{/each}
                </select>
              </label>
            </div>
            <div class="overflow-x-auto">
              <table class="table table-sm table-zebra tabular-nums">
                <thead><tr><th>ID</th><th>{m.opt_parameters()}</th><th>{m.opt_status()}</th><th>{m.opt_score()}</th>{#each metrics as key}<th>{metricLabels[key]()}</th>{/each}</tr></thead>
                <tbody>
                  {#each filtered.slice(page * pageSize, (page + 1) * pageSize) as trial (trial.id)}
                    <tr>
                      <td>
                        {#if trial.status === 'failed'}
                          <button class="link link-primary font-mono" title={trial.group} onclick={() => void openTrial(trial)}>{trial.id}</button>
                        {:else}
                          <a class="link link-primary font-mono" title={trial.group} href={trialHref(trial)}>{trial.id}</a>
                        {/if}
                      </td>
                      <td class="min-w-40">{params(trial.params)}</td>
                      <td class:text-error={trial.status === 'failed'}>{trialStatus(trial.status)}</td>
                      <td>{number(trial.score)}</td>{#each metrics as key}<td>{number(trial.metrics?.[key])}</td>{/each}
                    </tr>
                  {:else}<tr><td colspan="8">{m.opt_no_trials()}</td></tr>{/each}
                </tbody>
              </table>
            </div>
            {#if filtered.length > pageSize}
              <div class="mt-2 flex items-center justify-end gap-3 text-sm">
                <span class="tabular-nums">{page + 1} / {Math.ceil(filtered.length / pageSize)}</span>
                <button class="btn btn-sm btn-ghost" disabled={page === 0} onclick={() => page--}>{m.opt_previous()}</button>
                <button class="btn btn-sm btn-ghost" disabled={(page + 1) * pageSize >= filtered.length} onclick={() => page++}>{m.opt_next()}</button>
              </div>
            {/if}
          {:else}<p class="text-sm opacity-75">{m.opt_no_trials()}</p>{/if}
        </section>

        {#if result.trials.length}
          <section class="border-t border-base-300 pt-4">
            <h2 class="mb-3 text-lg font-semibold">{m.opt_heatmap()}</h2>
            {#if xAxis && yAxis}
              <div class="mb-3 text-xs opacity-75">{heatGroup}{#if windows.length > 1} · {date(Number(heatWindow))}{/if}</div>
              <div class="mb-3 flex flex-wrap gap-3">
                <label class="text-xs"><span class="mb-1 block">{m.opt_x()}</span>
                  <select class="select select-sm" value={xAxis} onchange={(event) => { xChoice = event.currentTarget.value; resetFilters(); }}>
                    {#each dimensions as name (name)}<option value={name}>{name}</option>{/each}
                  </select>
                </label>
                <label class="text-xs"><span class="mb-1 block">{m.opt_y()}</span>
                  <select class="select select-sm" value={yAxis} onchange={(event) => { yChoice = event.currentTarget.value; resetFilters(); }}>
                    {#each dimensions.filter((name) => name !== xAxis) as name (name)}<option value={name}>{name}</option>{/each}
                  </select>
                </label>
                <label class="text-xs"><span class="mb-1 block">{m.opt_metric()}</span>
                  <select class="select select-sm" bind:value={metric}>
                    {#each metrics.slice(0, 3) as key}<option value={key}>{metricLabels[key]()}</option>{/each}
                  </select>
                </label>
                {#each remaining as name (name)}
                  <label class="text-xs"><span class="mb-1 block">{name}</span>
                    <select class="select select-sm" value={fixed[name] ?? String(values[name][0])}
                      onchange={(event) => fixed[name] = event.currentTarget.value}>
                      {#each values[name] as value (value)}<option value={String(value)}>{number(value, 8)}</option>{/each}
                    </select>
                  </label>
                {/each}
              </div>
              <ul class="mb-2 flex flex-wrap gap-4 text-xs">
                <li><span class="text-base-content/65">—</span> {m.opt_missing()}</li>
                <li><span class="text-error">!</span> {m.opt_failed()}</li>
                <li><span class="text-warning">○</span> {m.opt_insufficient()}</li>
              </ul>
              <div class="overflow-x-auto">
                <table class="table table-xs w-auto text-center tabular-nums">
                  <thead><tr><th>{yAxis} / {xAxis}</th>
                    {#each values[xAxis].slice(xPage * heatPageSize, (xPage + 1) * heatPageSize) as x (x)}<th scope="col">{number(x, 8)}</th>{/each}
                  </tr></thead>
                  <tbody>
                    {#each values[yAxis].slice(yPage * heatPageSize, (yPage + 1) * heatPageSize) as y (y)}
                      <tr><th scope="row">{number(y, 8)}</th>
                        {#each values[xAxis].slice(xPage * heatPageSize, (xPage + 1) * heatPageSize) as x (x)}
                          {@const cell = cells.get(`${x} / ${y}`)}
                          <td class="border border-base-300 p-0">
                            {#if cell && cell.status !== 'failed'}
                              <a class="block min-h-7 w-full min-w-12 px-2 leading-7 hover:underline focus-visible:outline-2 focus-visible:outline-primary"
                                style={heatStyle(cell)} href={trialHref(cell)}
                                aria-label={`${xAxis} ${x}, ${yAxis} ${y}, ${trialStatus(cell.status)}, ${number(cell.metrics?.[metric])}`}>
                                {cell.status === 'insufficient' ? '○' : number(cell.metrics?.[metric])}
                              </a>
                            {:else if cell}
                              <button class="block min-h-7 w-full min-w-12 px-2 hover:underline focus-visible:outline-2 focus-visible:outline-primary"
                                style={heatStyle(cell)} title={trialStatus(cell.status)}
                                aria-label={`${xAxis} ${x}, ${yAxis} ${y}, ${trialStatus(cell.status)}, ${number(cell.metrics?.[metric])}`}
                                onclick={() => void openTrial(cell)}>
                                {#if cell.status === 'failed'}<span class="text-error">!</span>
                                {:else if cell.status === 'insufficient'}<span class="text-warning">○</span>
                                {:else}{number(cell.metrics?.[metric])}{/if}
                              </button>
                            {:else}<span class="text-base-content/65" title={m.opt_missing()}>—</span>{/if}
                          </td>
                        {/each}
                      </tr>
                    {/each}
                  </tbody>
                </table>
              </div>
              <div class="mt-2 flex flex-wrap gap-4">
                {#if values[xAxis].length > heatPageSize}
                  <div class="flex items-center gap-2 text-xs">{xAxis}
                    <button class="btn btn-xs" disabled={!xPage} onclick={() => xPage--}>{m.opt_previous()}</button>
                    <button class="btn btn-xs" disabled={(xPage + 1) * heatPageSize >= values[xAxis].length} onclick={() => xPage++}>{m.opt_next()}</button>
                  </div>
                {/if}
                {#if values[yAxis].length > heatPageSize}
                  <div class="flex items-center gap-2 text-xs">{yAxis}
                    <button class="btn btn-xs" disabled={!yPage} onclick={() => yPage--}>{m.opt_previous()}</button>
                    <button class="btn btn-xs" disabled={(yPage + 1) * heatPageSize >= values[yAxis].length} onclick={() => yPage++}>{m.opt_next()}</button>
                  </div>
                {/if}
              </div>
            {:else}<p class="text-sm opacity-75">{m.opt_heat_axes()}</p>{/if}
          </section>
        {/if}

        {#if selected}
          <section class="space-y-3 border-t border-base-300 pt-4" aria-label={m.opt_trial_detail()} tabindex="-1" bind:this={detailElement}>
            <div class="flex items-start justify-between gap-3">
              <h2 class="text-lg font-semibold">{m.opt_trial_detail()} <span class="font-mono text-sm">{selected.id}</span></h2>
              <button class="btn btn-sm btn-ghost" onclick={() => selected = undefined}>{m.opt_close()}</button>
            </div>
            <p class="text-sm">{selected.group} · {trialStatus(selected.status)}</p>
            <RunProvenance source={m.u5_provenance_trial_row()} {...selectedWindows} />
            <p class="break-words text-sm tabular-nums">{params(selected.params)}</p>
            {#if activeID}
              <a class="btn btn-sm btn-outline" href={localizeHref(`/backtest/new?${trialSearch(activeID, selected.id)}`)}>{m.research_trial_new()}</a>
            {/if}
            {#if selected.metrics}{@render metricSummary(selected.metrics)}{/if}
            {#if selected.error}<p class="break-words text-sm text-error">{selected.error}</p>{/if}
            {#if detailError}<p role="alert" class="text-sm text-error">{detailError}</p>{/if}
            {#if detail}
              <details>
                <summary class="cursor-pointer text-sm">{m.opt_details()} · {m.u5_provenance_trial_detail()}</summary>
                <pre class="mt-2 max-h-96 overflow-auto rounded bg-base-200 p-3 text-xs">{JSON.stringify(detail, null, 2)}</pre>
              </details>
            {:else if !detailError && selected.status !== 'failed'}<p class="text-sm opacity-75">{m.opt_loading()}</p>{/if}
          </section>
        {/if}
      {/if}
    </div>
  </div>
</main>
