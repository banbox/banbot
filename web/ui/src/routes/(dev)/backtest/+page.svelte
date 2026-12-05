<script lang="ts">
  import { displayTimezone } from '$lib/stores/timezone';
  import { onMount } from 'svelte';
  import { getApi, postApi } from '$lib/netio';
  import {alerts} from '$lib/stores/alerts';
  import { cancelBacktest, cancelled, compareLimit, isActive, type BacktestTask as BtTask } from '$lib/backtest/api';
  import * as m from '$lib/paraglide/messages.js'
  import { goto } from '$app/navigation';
  import { showPairs } from '$lib/dev/common';
  import { fmtDateStr } from '$lib/dateutil';
  import Icon from "$lib/Icon.svelte";
  import LinePath from "$lib/LinePath.svelte";
  import {localizeHref} from "$lib/paraglide/runtime";
  import {modals} from "$lib/stores/modals";
  import type {StrVal} from "$lib/common";

  import { taskReport, reportIdentity, legacyMetric, riskMetric } from '$lib/results/report';

  let tasks = $state<BtTask[]>([]);
  let strats = $state<StrVal[]>([]);
  let periods = $state<string[]>([]);
  let ranges = $state<string[]>([]);
  let hoveredCard = $state<number|null>(null);

  let selectedStrat = $state('');
  let selectedPeriod = $state('');
  let selectedRange = $state<string | null>(null);
  let hasPrev = $state(false);
  let hasNext = $state(true);
  let loading = $state(false);

  let isMultiSelect = $state(false);
  let selectedTasks = $state<BtTask[]>([]);
  const compareUrl = $derived(selectedTasks.length >= 2 && selectedTasks.length <= compareLimit
    ? localizeHref(`/backtest/compare?ids=${selectedTasks.map(task => task.id).join(',')}`) : '');
  const groups = $derived.by(() => {
    const batches = new Map<string, BtTask[]>();
    const result: { batchId?: string; tasks: BtTask[] }[] = [];
    for (const task of tasks) {
      if (!task.batchId) {
        result.push({ tasks: [task] });
      } else {
        let batch = batches.get(task.batchId);
        if (!batch) {
          batch = [];
          batches.set(task.batchId, batch);
          result.push({ batchId: task.batchId, tasks: batch });
        }
        batch.push(task);
      }
    }
    return result;
  });
  let pageCursor: number | undefined;
  let fetching = false;
  let requestSequence = 0;
  let cancelling = $state<number[]>([]);

  let pageSize = 12;

  let editingTask = $state<BtTask|null>(null);
  let editingNote = $state('');

  onMount(() => {
    void loadOptions();
    const timer = setInterval(() => {
      if (!fetching && tasks.some(task => isActive(task.status))) void doFetchTasks(pageCursor, false);
    }, 3000);
    return () => clearInterval(timer);
  });

  async function loadOptions() {
    const rsp = await getApi('/dev/bt_options');
    if(rsp.code != 200) {
      console.error('load options failed', rsp);
      alerts.error(rsp.msg || 'load options failed');
      return;
    }
    strats = rsp.strats || [];
    periods = rsp.periods || [];
    ranges = rsp.ranges || [];
  }

  async function loadPage(next: boolean) {
    console.log('fetch tasks on load page', next);
    if(next) {
      await fetchTasks(tasks[tasks.length - 1].id);
    } else {
      await fetchTasks();
    }
  }
  
  async function fetchTasks(maxId?: number) {
    if(loading) return;
    await doFetchTasks(maxId, true);
  }

  async function doFetchTasks(maxId?: number, show: boolean = true) {
    const request = ++requestSequence;
    fetching = true;
    if (show) loading = true;
    const rsp = await getApi('/dev/bt_tasks', {
      mode: 'backtest',
      strat: selectedStrat,
      period: selectedPeriod,
      range: selectedRange,
      assets: true,
      limit: pageSize,
      maxId: maxId || 0
    });
    if (request !== requestSequence) return;
    fetching = false;
    if (show) loading = false;
    if(rsp.code != 200) {
      console.error('load backtest tasks failed', rsp);
      if (show) alerts.error(rsp.msg || 'load backtest tasks failed');
      return;
    }
    tasks = rsp.data;
    pageCursor = maxId;
    hasPrev = !!(maxId && maxId > 0);
    hasNext = tasks.length >= pageSize;
  }

  function showStrats(name: string) {
    if(name.includes(',')) {
      const parts = name.split(',');
      return parts[0] + ' & ' + (parts.length - 1) + ' More';
    }
    return name;
  }

  function taskTooltip(task: BtTask){
    var base = `ID: ${task.id}
Path: $/backtest/${task.path}`
    if(task.status === 3 && !taskReport(task).unified && !task.engines?.includes('factor')){
      return base + `
${m.max_open_orders()}: ${task.maxOpenOrders || '-'}
${m.bar_num()}: ${task.barNum || '-'}
${m.max_drawdown_val()}: ${task.maxDrawDownVal?.toFixed(2) || '-'}
${m.show_drawdown_val()}: ${task.showDrawDownVal?.toFixed(2) || '-'}
${m.show_drawdown()}: ${task.showDrawDownPct?.toFixed(2) || '-'}%
${m.tot_fee()}: ${task.totFee?.toFixed(2) || '-'}`
    }else if(task.status === 4){
      return base + `
Error: ${taskReport(task).report?.Errors?.join('\n') || task.info}`
    }
    return base
  }

  $effect(() => {
    // 这行不能删除，用于监控变化
    console.log('filter changed', selectedStrat, selectedPeriod, selectedRange);
    setTimeout(() => {
      fetchTasks();
    }, 0)
  });

  function clickTask(task: BtTask) {
    if(!task.path) {
      alerts.warning(m.bt_result_not_exist());
    }else{
      goto(localizeHref(`/backtest/item?id=${task.id}`))
    }
  }

  function toggleMultiSelect() {
    isMultiSelect = !isMultiSelect;
    selectedTasks = [];
  }

  function toggleTaskSelection(task: BtTask, event: MouseEvent) {
    if (!isMultiSelect) return;
    event.preventDefault();
    event.stopPropagation();
    
    const idx = selectedTasks.findIndex(t => t.id === task.id);
    if (idx >= 0) {
      selectedTasks = selectedTasks.filter(t => t.id !== task.id);
    } else {
      selectedTasks = [...selectedTasks, task];
    }
    
  }

  async function cancelTask(task: BtTask) {
    if (!await modals.confirm(m.bt_confirm_cancel({ id: task.id }))) return;
    cancelling = [...cancelling, task.id];
    const result = await cancelBacktest(task.id);
    cancelling = cancelling.filter(id => id !== task.id);
    if (result.code !== 200) {
      alerts.error(result.msg || m.bt_request_failed());
      return;
    }
    const current = tasks.find(item => item.id === task.id);
    if (current) current.status = cancelled;
  }

  async function delActiveReports(){
    const delNum = selectedTasks.length;
    if (delNum == 0){
      return
    }
    const ok = await modals.confirm(m.confirm_delete_n({src: delNum}));
    if (!ok) return;
    const ids = selectedTasks.map(t => t.id);
    const rsp = await postApi("/dev/del_bt_reports", {ids});
    if (rsp.code != 200) {
      alerts.error(rsp.msg || 'Failed to delete reports');
      return;
    }
    if (rsp.fail){
      alerts.warning(m.delete_result(rsp as any))
    }else{
      alerts.success(m.delete_result(rsp as any))
    }
    if(rsp.success){
      selectedTasks = [];
      await fetchTasks();
    }
  }

  function isTaskSelected(task: BtTask) {
    return selectedTasks.some(t => t.id === task.id);
  }

  function openNoteDialog(e: Event, task: BtTask) {
    e.stopPropagation();
    editingTask = task;
    editingNote = task.note || '';
  }

  function closeNoteDialog() {
    editingTask = null;
    editingNote = '';
  }

  async function saveNote() {
    if (!editingTask) return;
    
    const rsp = await postApi('/dev/update_note', {
      taskId: editingTask.id,
      note: editingNote
    });

    if (rsp.code != 200) {
      alerts.error(rsp.msg || 'Failed to update note');
      return;
    }

    editingTask.note = editingNote;
    closeNoteDialog();
  }
</script>

<style>
  .custom-tooltip {
    position: absolute;
    background: #333;
    color: white;
    padding: 8px;
    border-radius: 4px;
    font-size: 14px;
    z-index: 1000;
    white-space: pre-line;
    pointer-events: none;
    max-width: 300px;
    top: 100%;
    left: 50%;
    transform: translateX(-50%);
  }
  .loc-top {
    top: auto;
    bottom: 100%;
  }
</style>

<div class="container mx-auto max-w-[1500px] px-4 py-6">
  <div class="flex flex-wrap justify-between items-center gap-4 mb-6">
    <div class="flex flex-wrap gap-4">
      <select class="select" bind:value={selectedStrat}>
        <option value="">{m.all_strats()}</option>
        {#each strats as item}
          <option value={item.str}>{item.str}({item.val})</option>
        {/each}
      </select>

      <select class="select" bind:value={selectedPeriod}>
        <option value="">{m.all_periods()}</option>
        {#each periods as period}
          <option value={period}>{period}</option>
        {/each}
      </select>

      <select class="select" bind:value={selectedRange}>
        <option value={null}>{m.all_ranges()} (UTC)</option>
        {#each ranges as range}
          <option value={range}>{range} (UTC)</option>
        {/each}
      </select>

      <button class="btn" disabled={loading} onclick={() => fetchTasks()}>
        {#if loading}
        <span class="loading loading-spinner"></span>
        {/if}
        {m.refresh()}
      </button>
    </div>

    <div class="flex gap-4">
      <button class="btn" onclick={toggleMultiSelect}>
        {isMultiSelect ? m.exit_select() : m.multi_select()}
      </button>
      {#if !isMultiSelect}
        <a class="btn btn-primary" href={localizeHref("/backtest/new")}>{m.run_backtest()}</a>
      {:else}
        {#if compareUrl}
          <a class="btn btn-primary" href={compareUrl}>{m.bt_compare()}</a>
        {:else if selectedTasks.length > compareLimit}
          <span class="self-center text-sm text-warning">{m.bt_compare_limit()}</span>
        {/if}
        <a class="btn btn-error" onclick={delActiveReports}>{m.delete_()}</a>
      {/if}
    </div>
  </div>

  {#snippet taskCard(task: BtTask, tidx: number)}
      {@const metadata = taskReport(task)}
      {@const identity = metadata.report ? reportIdentity(metadata.report) : null}
      {@const isUnified = metadata.unified || !!task.engines?.includes('factor')}
      {@const engines = identity?.engines || task.engines?.join(', ') || 'time_series'}
      {@const executionMode = identity?.modes || task.executionMode || '-'}
      <div class="card bg-base-100 shadow hover:shadow-lg transition-shadow duration-200 cursor-pointer relative overflow-hidden {isTaskSelected(task) ? 'ring-2 ring-primary' : ''}"
           onclick={(e) => isMultiSelect ? toggleTaskSelection(task, e) : clickTask(task)} 
           onmouseenter={() => hoveredCard = tidx}
           onmouseleave={() => hoveredCard = null}>
        {#if task.reals && task.reals.length > 0}
          <LinePath
            reals={task.reals}
            used={task.used || []}
            realsColor="#36A2EB"
            usedColor="#FF6384"
            strokeWidth={1}
          />
        {/if}
        {#if hoveredCard === tidx}
          <div class="custom-tooltip {tidx >= 3 ? 'loc-top' : ''}">{taskTooltip(task)}</div>
        {/if}
        <div class="card-body p-5 relative" style="z-index: 1;">
          <!-- 第一行 -->
          <div class="flex justify-between items-center mb-3">
            <div class="flex items-center gap-3">
              <h2 class="text-lg font-bold" title={task.strats}>
                {showStrats(task.strats)}
              </h2>
              <div class="text-sm opacity-60">{task.periods}</div>
            </div>
            {#if task.status === 3}
              <div class="text-2xl font-bold">{legacyMetric(task.profitRate, isUnified, 1, '%')}</div>
            {:else if task.status === cancelled}
              <span class="badge badge-neutral">{m.bt_cancelled()}</span>
            {:else if task.status === 6}
              <a class="badge badge-warning link" href={localizeHref(`/tasks?id=${task.id}`)} onclick={(event) => event.stopPropagation()}>{m.task_interrupted()}</a>
            {:else if task.status === 4}
              <Icon name="alert" class="size-6 text-red-700"/>
            {:else}
              {#if task.status === 1}
                <div class="badge badge-lg badge-neutral">{m.pending()}</div>
              {:else}
                <div class="radial-progress text-primary" style="--value:{(task.progress || 0) * 100}; --size:2.5rem; --thickness: 2px;" role="progressbar">
                  {((task.progress || 0) * 100).toFixed(0)}%
                </div>
              {/if}
            {/if}
          </div>

          <!-- 第二行 -->
          <div class="flex flex-wrap gap-2 mb-3 text-xs">
            <span class="badge badge-outline">{m.result_engine()}: {engines}</span>
            {#if executionMode !== '-'}<span class="badge badge-outline">{m.result_execution_mode()}: {executionMode}</span>{/if}
            {#if identity}<span class="badge badge-outline">{m.result_account_id()}: {identity.accounts}</span>{/if}
          </div>
          {#if metadata.report}
            <div class="space-y-1 mb-3 text-xs">
              {#each metadata.report.Results || [] as result, resultIndex (resultIndex)}
                {#if result.Engine === 'factor'}
                  <div class="flex flex-wrap gap-x-3 gap-y-1">
                    <span class="font-semibold">{result.StrategyID}</span>
                    <span>{m.result_decisions()}: {result.Decisions}</span>
                    <span class:text-error={result.Unresolved > 0}>{m.result_unresolved()}: {result.Unresolved}</span>
                  </div>
                {/if}
              {/each}
            </div>
          {/if}
          <div class="flex justify-between items-center mb-5">
            <div class="text-sm opacity-60">
              {fmtDateStr(task.startAt, 'YYYYMMDD', $displayTimezone)} - {fmtDateStr(task.stopAt, 'YYYYMMDD', $displayTimezone)}
            </div>
            <div class="text-sm opacity-60">{showPairs(task.pairs)}</div>
            {#if task.status === 3}
              <div class="text-sm opacity-80">{m.max_drawdown_short()}: {legacyMetric(task.maxDrawdown, isUnified, 1, '%')}</div>
            {:else if task.status === 4}
              <div class="text-sm text-error">{metadata.report?.Errors?.join('; ') || task.info || metadata.report?.Status || '-'}</div>
            {/if}
          </div>
        
          {#if task.batchParams}
            <p class="text-xs break-all">{Object.entries(task.batchParams).map(([key, value]) => `${key} = ${value}`).join(' · ')}</p>
          {/if}
          {#if task.status === 3}
          <div class="grid grid-cols-2 sm:grid-cols-3 gap-4 mb-4">
            <div>
              <div class="text-xs opacity-60 mb-1">{m.sharpe_ratio()}</div>
              <div class="text-base font-medium">{legacyMetric(task.sharpe, isUnified, 2)}</div>
            </div>
            <div>
              <div class="text-xs opacity-60 mb-1">{m.sortino_ratio()}</div>
              <div class="text-base font-medium">{legacyMetric(task.sortinoRatio, isUnified, 2)}</div>
            </div>
            <div>
              <div class="text-xs opacity-60 mb-1">{m.ulcer_index()}</div>
              <div class="text-base font-medium">{riskMetric(task.ulcerIndex, '%', isUnified)}</div>
            </div>
            <div>
              <div class="text-xs opacity-60 mb-1">{m.ulcer_performance_index()}</div>
              <div class="text-base font-medium">{riskMetric(task.ulcerPerformanceIndex, '', isUnified)}</div>
            </div>
            <div>
              <div class="text-xs opacity-60 mb-1">{m.order_num()}</div>
              <div class="text-base font-medium">{legacyMetric(task.orderNum, isUnified)}</div>
            </div>
            <div>
              <div class="text-xs opacity-60 mb-1">{m.win_rate()}</div>
              <div class="text-base font-medium">{legacyMetric(task.winRate, isUnified, 1, '%')}</div>
            </div>
          </div>

          <div class="grid grid-cols-3 gap-2 text-xs opacity-60 pt-3 border-t border-base-200">
            <div>{m.leverage()}: {legacyMetric(task.leverage, isUnified, undefined, 'x')}</div>
            <div>{m.init_amount()}: {legacyMetric(task.walletAmount, isUnified)}</div>
            <div>{m.stake_amount()}: {legacyMetric(task.stakeAmount, isUnified)}</div>
          </div>
          {/if}

          <div class="flex justify-between items-center text-xs opacity-60 pt-3 border-t border-base-200">
            <div class="min-w-[150px]">{fmtDateStr(task.createAt, 'YYYY-MM-DD HH:mm:ss', $displayTimezone)}</div>
            <div class="truncate hover:cursor-pointer"
                 title={task.note || ''} onclick={(e) => openNoteDialog(e, task)}>
              {task.note || m.edit_note()}
            </div>
          </div>
          {#if isActive(task.status) && !isMultiSelect}
            <div class="card-actions justify-end">
              <button class="btn btn-outline btn-sm" disabled={cancelling.includes(task.id)}
                onclick={(event) => { event.stopPropagation(); void cancelTask(task); }}>{m.bt_cancel_task()}</button>
            </div>
          {/if}
        </div>
      </div>
  {/snippet}

  <div class="grid grid-cols-1 md:grid-cols-2 xl:grid-cols-3 gap-6 mb-6">
    {#each groups as group (group.batchId ?? group.tasks[0].id)}
      {#if group.batchId}
        <div class="col-span-full flex flex-wrap items-start gap-x-4 gap-y-2 border-b border-base-300 py-2">
          <details class="flex-1 min-w-0">
            <summary class="cursor-pointer py-1 font-medium">
              {m.bt_batch({ id: group.batchId.slice(0, 8), count: group.tasks[0].batchSize ?? group.tasks.length })}
            </summary>
            <div class="grid grid-cols-1 md:grid-cols-2 xl:grid-cols-3 gap-4 mt-3">
              {#each group.tasks as task (task.id)}
                {@render taskCard(task, tasks.indexOf(task))}
              {/each}
            </div>
          </details>
          {#if (group.tasks[0].batchSize ?? group.tasks.length) >= 2}
            <a class="btn btn-outline btn-sm" href={localizeHref(`/backtest/compare?batch=${encodeURIComponent(group.batchId)}`)}>{m.bt_compare_batch()}</a>
          {/if}
        </div>
      {:else}
        {@render taskCard(group.tasks[0], tasks.indexOf(group.tasks[0]))}
      {/if}
    {/each}
  </div>

  <!-- 备注编辑对话框 -->
  {#if editingTask}
    <div class="modal modal-open">
      <div class="modal-box">
        <h3 class="font-bold text-lg mb-4">{m.edit_note()}</h3>
        <textarea class="textarea textarea-bordered w-full h-32" 
                  bind:value={editingNote} 
                  placeholder={m.enter_note()}></textarea>
        <div class="modal-action">
          <button class="btn" onclick={closeNoteDialog}>{m.cancel()}</button>
          <button class="btn btn-primary" onclick={saveNote}>{m.save()}</button>
        </div>
      </div>
      <div class="modal-backdrop" onclick={closeNoteDialog}></div>
    </div>
  {/if}

  <!-- 分页器 -->
  {#if hasPrev || hasNext}
    <div class="flex justify-center">
      <div class="join">
        <button class="join-item btn" onclick={() => loadPage(false)} disabled={!hasPrev}>«</button>
        <button class="join-item btn" onclick={() => loadPage(true)} disabled={!hasNext}>»</button>
      </div>
    </div>
  {/if}
</div>
