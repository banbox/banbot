<script lang="ts">
  import * as m from '$lib/paraglide/messages.js'
  import CodeMirror from '$lib/dev/CodeMirror.svelte';
  import { oneDark } from '@codemirror/theme-one-dark';
  import type { Extension } from '@codemirror/state';
  import { onMount, untrack } from 'svelte';
  import { page } from '$app/state';
  import { goto } from '$app/navigation';
  import { resolve } from '$app/paths';
  import { getApi, postApi } from '$lib/netio';
  import {alerts} from "$lib/stores/alerts"
  import AllConfig from '$lib/dev/AllConfig.svelte';
  import Modal from '$lib/kline/Modal.svelte';
  import {localizeHref} from "$lib/paraglide/runtime";
  import { site } from '$lib/stores/site';
  import {clickCompile} from "$lib/dev/common";
  import { backtestSnapshot, rerunBacktest, submitGrid } from '$lib/backtest/api';
  import { dataSearch, dataSelection, researchEvidence, type DataSelection, type ResearchDraftSource } from '$lib/backtest/research';
  import { displayTimezone } from '$lib/stores/timezone';
  import { fmtDateStr } from '$lib/dateutil';
  import FactorParameters from '$lib/backtest/FactorParameters.svelte';
  import { currentFactorDraft, type FactorDefinition, type FactorEdit, type FactorPolicy } from '$lib/backtest/factorParams';

  let separateStrat = $state(false);
  let theme: Extension | null = $state(oneDark);
  let editor: CodeMirror | null = $state(null);
  let configDrawer = $state(false);
  let configReady = $state(false);
  let showDuplicate = $state(false);
  let showCompile = $state(false);
  let disableMainBtn = $state(false);
  let dupMode = $state('');
  let activeTab = $state('');
  let tabs: Record<string, string> = $state({});
  const configText = $derived(tabs[activeTab] ?? '');
  let strats: string[] = $state([]);
  let searchQuery = $state('');
  type Inspection = {
    version: number;
    engines: string[];
    execution_mode: string;
    data_checked: boolean;
    data_coverage?: (DataSelection & { pair: string; gaps?: [number, number][]; unchecked?: boolean })[];
    strategies: {engine: string; name: string; id: string; account: string; timeframe?: string; resolved?: Record<string, unknown>}[];
    warnings: {code: string; message: string}[];
    origins: Record<string, {Source: string; Kind: string}>;
    effective_config: string;
  };
  let catalog = $state<{definitions: string[]; portfolio_builders: string[]; factor_strategies?: FactorDefinition[] | null} | null>(null);
  let configRevision = $state(0);
  let factorsOpen = $state(false);
  let factorResult = $state<{revision: number; policies: FactorPolicy[] | null; error: string} | null>(null);
  const currentFactors = $derived(factorResult?.revision === configRevision ? factorResult : null);
  let savingFactors = $state(false);
  let factorEditStale = $state(false);
  let inspection = $state<Inspection | null>(null);
  let checking = $state(false);
  let checkedDraft = $state('');
  let checkError = $state('');
  let sourceID = $state('');
  let sourceConfig = $state('');
  let sourceSeparate = $state(false);
  let submitting = $state(false);
  let useGrid = $state(false);
  let gridText = $state('');
  let draftNotice = $state('');
  let draftSource = $state<ResearchDraftSource>();
  const draftDate = (ms: number) => fmtDateStr(ms, 'YYYY-MM-DD HH:mm:ss.SSS', $displayTimezone);
  const changes = $derived.by(() => {
    if (!sourceConfig || configText === sourceConfig) return null;
    const before = sourceConfig.split('\n');
    const after = configText.split('\n');
    let start = 0;
    while (start < before.length && start < after.length && before[start] === after[start]) start++;
    let end = 0;
    while (end < before.length - start && end < after.length - start && before[before.length - end - 1] === after[after.length - end - 1]) end++;
    return { before: before.slice(start, before.length - end), after: after.slice(start, after.length - end) };
  });
  const currentDraft = $derived(JSON.stringify(tabs));

  let filteredStrats: string[] = $derived.by(() => {
    if (!searchQuery) return strats;
    return strats.filter(strat => 
      strat.toLowerCase().includes(searchQuery.toLowerCase())
    );
  });

  onMount(async () => {
    sourceID = page.url.searchParams.get('from') || '';
    const optimization = page.url.searchParams.get('optimization');
    const trial = page.url.searchParams.get('trial');
    const range = dataSelection(page.url.searchParams);
    let arr = ['config.yml', 'config.local.yml'];
    let paths = arr.map(v => "@" + v);
    const [stratRsp, catalogRsp, rsp] = await Promise.all([
      getApi('/dev/available_strats'), getApi('/dev/strategy_catalog'),
      sourceID ? backtestSnapshot(sourceID, true) : optimization && trial
        ? getApi('/dev/opt_trial_draft', { id: optimization, trial })
        : getApi('/dev/texts', {paths})
    ]);
    if (stratRsp.code === 200) strats = stratRsp.data;
    else alerts.error(stratRsp.msg || 'load strats failed');
    if (catalogRsp.code === 200 && catalogRsp.data?.version === 1) catalog = catalogRsp.data;
    if(rsp.code != 200) {
      alerts.error(rsp.msg || 'load config failed');
      return;
    }
    if (sourceID || (optimization && trial)) {
      sourceConfig = rsp.data.config;
      sourceSeparate = rsp.data.separate === true;
      draftSource = rsp.data.source;
      if (rsp.data.legacy) draftNotice = m.research_trial_legacy();
      separateStrat = sourceSeparate;
      tabs = { 'config.yml': sourceConfig };
      pickTab('config.yml');
      configReady = true;
      return;
    }
    paths.forEach(p => {
      if(rsp[p]){
        activeTab = p.substring(1);
        tabs[activeTab] = rsp[p];
      }
    })
    if (range) {
      const draft = await postApi('/dev/bt_data_draft', { ...editorConfigs(), ...range });
      if (draft.code === 200) {
        activeTab = 'config.yml';
        tabs = { [activeTab]: draft.data.config };
        draftSource = draft.data.source;
        draftNotice = m.research_data_draft();
      } else {
        alerts.error(draft.msg || m.bt_request_failed());
      }
    }
    pickTab(activeTab);
    configReady = true;
  });

  function pickTab(tab: string) {
    activeTab = tab;
    if (tab) editor?.setValue(tab, tabs[tab]);
  }

  function onTextChange(value: string, tab?: string) {
    if (!tab || tabs[tab] === value) return;
    tabs[tab] = value;
    configRevision++;
  }

  function editorConfigs() {
    const configs: Record<string, string> = {};
    const paths = Object.keys(tabs).map(key => `@${key}`);
    for (const key of Object.keys(tabs)) configs[`@${key}`] = tabs[key];
    return {configs, paths};
  }

  $effect(() => {
    if (!factorsOpen || !configReady || !Array.isArray(catalog?.factor_strategies)) return;
    const revision = configRevision;
    if (untrack(() => factorResult?.revision === revision)) return;
    let active = true;
    const timer = setTimeout(async () => {
      if (!factorsOpen || revision !== configRevision) return;
      const request = editorConfigs();
      const rsp = await postApi('/dev/factor_params_draft', request);
      if (!active || !factorsOpen || revision !== configRevision) return;
      const draft = rsp.code === 200 ? currentFactorDraft(rsp.data, revision, configRevision, request.paths) : null;
      factorResult = {
        revision,
        policies: draft?.policies ?? null,
        error: draft ? '' : factorDraftError(rsp.code, rsp.msg)
      };
    }, 300);
    return () => {
      active = false;
      clearTimeout(timer);
    };
  });

  function factorDraftError(code: number, message?: string) {
    if (code === 404 || code === 503) return m.factor_params_unavailable();
    return message || m.factor_params_failed();
  }

  async function editFactorParams(edit: FactorEdit) {
    if (savingFactors || !currentFactors?.policies) return false;
    const revision = configRevision;
    savingFactors = true;
    factorEditStale = false;
    const request = editorConfigs();
    const rsp = await postApi('/dev/factor_params_draft', { ...request, ...edit });
    savingFactors = false;
    if (revision !== configRevision) {
      factorEditStale = true;
      return false;
    }
    const draft = rsp.code === 200 ? currentFactorDraft(rsp.data, revision, configRevision, request.paths, true) : null;
    if (!draft || draft.config === undefined) {
      factorResult = { revision, policies: currentFactors.policies, error: factorDraftError(rsp.code, rsp.msg) };
      return false;
    }
    const tab = draft.path.slice(1);
    if (tab in tabs) tabs[tab] = draft.config;
    else tabs = { [tab]: draft.config, ...tabs };
    if (!activeTab || activeTab === tab) pickTab(tab);
    factorResult = { revision: ++configRevision, policies: draft.policies, error: '' };
    return true;
  }

  async function checkConfig() {
    const draft = currentDraft;
    checking = true;
    checkError = '';
    inspection = null;
    const rsp = await postApi('/dev/backtest_preflight', editorConfigs());
    checking = false;
    if (draft !== currentDraft) { checkError = m.preflight_stale(); return; }
    if (rsp.code !== 200) {
      checkError = rsp.code === 404 || rsp.code === 503 ? m.preflight_unavailable() : rsp.msg || 'Configuration check failed';
      return;
    }
    if (rsp.data?.version !== 1) { checkError = m.preflight_unavailable(); return; }
    inspection = rsp.data;
    checkedDraft = draft;
  }

  async function startBacktest() {
    if (submitting || savingFactors) return;
    if (!configText) {
      alerts.error("config is empty");
      return;
    }

    const {configs, paths} = editorConfigs();
    let grid: unknown;
    if (useGrid) {
      try {
        grid = JSON.parse(gridText);
      } catch {
        alerts.error(m.bt_invalid_grid());
        return;
      }
      if (!grid || typeof grid !== 'object' || Array.isArray(grid)) {
        alerts.error(m.bt_invalid_grid());
        return;
      }
    }
    submitting = true;
    const rsp = useGrid ? await submitGrid({ configs, paths, separate: separateStrat, grid })
      : sourceID && sourceConfig === configText && sourceSeparate === separateStrat ? await rerunBacktest(sourceID)
      : await postApi('/dev/run_backtest', {
      separate: separateStrat,
      configs: configs,
      paths: paths,
      dupMode: dupMode
    });
    submitting = false;
    if (rsp.code >= 400 && rsp.msg && rsp.msg.indexOf("already_exist") >= 0) {
      showDuplicate = true;
      return;
    }

    if (rsp.code === 200) {
      alerts.success(m.add_bt_ok());
      await goto(localizeHref('/backtest'));
    } else {
      console.error('run backtest fail', rsp);
      alerts.error(rsp.msg || "run backtest fail");
    }
  }

  async function clickDuplicate(type: string) {
    showDuplicate = false;
    if (type === 'backup_start') {
      dupMode = 'backup';
    }else if (type === 'overwrite_start') {
      dupMode = 'overwrite';
    }else{
      return;
    }
    startBacktest();
  }

  async function clickBacktest(){
    if($site.dirtyBin){
      showCompile = true
    }else{
      await startBacktest();
    }
  }

  async function clickCompileOrNot(choose: string){
    showCompile = false;
    if(choose == 'compile'){
      disableMainBtn = true;
      await clickCompile()
      disableMainBtn = false;
    }else if(choose == 'just_backtest'){
      $site.dirtyBin = false;
      await startBacktest();
    }
  }

  async function copyToClipboard(text: string) {
    await navigator.clipboard.writeText(text);
    alerts.success(m.copied());
  }

</script>

<Modal title={m.duplicate_backtest()} buttons={['backup_start', 'overwrite_start', 'cancel']} show={showDuplicate} 
click={clickDuplicate} center={true} width={600}>
  {m.backtest_duplicate_info()}
</Modal>

<Modal title={m.confirm()} buttons={['compile', 'just_backtest', 'cancel']} show={showCompile}
       click={clickCompileOrNot} center={true} width={400}>
  {m.build_for_backtest()}
</Modal>

<div class="drawer drawer-end">
  <input id="config-drawer" type="checkbox" class="drawer-toggle" bind:checked={configDrawer} />
  <div class="drawer-content">
    <div class="container mx-auto px-4 py-6">
      <div class="flex flex-col gap-6 md:flex-row">
        <!-- 左侧策略列表 -->
        <div class="order-last w-full shrink-0 bg-base-200 rounded-lg p-3 md:order-none md:w-40 lg:w-[15%]">
          <h2 class="text-lg font-bold mb-2 text-primary">{m.registered_strats()}</h2>
          <div class="mb-3">
            <input type="text" placeholder="Search ..." class="input input-sm" bind:value={searchQuery}/>
          </div>
          <div class="space-y-0.5">
            {#each filteredStrats as strat}
              <div 
                class="px-2 py-1 rounded cursor-pointer hover:bg-primary hover:bg-opacity-10 transition-all duration-200 text-sm"
                onclick={() => copyToClipboard(strat)}
              >
                {strat}
              </div>
            {/each}
          </div>
          {#if catalog}
            <h3 class="font-semibold mt-6 mb-2">{m.catalog_definitions()}</h3>
            {#each catalog.definitions as definition (definition)}
              <button class="btn btn-ghost btn-sm w-full justify-start" onclick={() => copyToClipboard(definition)}>{definition}</button>
            {/each}
            <h3 class="font-semibold mt-4 mb-2">{m.catalog_builders()}</h3>
            {#each catalog.portfolio_builders as builder (builder)}
              <button class="btn btn-ghost btn-sm w-full justify-start" onclick={() => copyToClipboard(builder)}>{builder}</button>
            {/each}
          {/if}
        </div>

        <!-- 右侧主内容区 -->
        <div class="min-w-0 flex-1">
          <div class="flex flex-wrap justify-between items-center gap-3 mb-6">
            <h2 class="text-2xl font-bold">{m.run_backtest()}</h2>
            <a class="btn btn-outline" href={localizeHref("/backtest")}>{m.backtest_history()}</a>
          </div>

          <div class="mb-12">
            <div class="flex justify-between items-center mb-2">
              <div>
                <div class="tabs tabs-box tabs-sm">
                  {#each Object.keys(tabs) as tab}
                    <input type="radio" class="tab" aria-label={tab} checked={activeTab === tab}
                           onclick={() => pickTab(tab)}/>
                  {/each}
                </div>
                <p class="mt-2 text-sm opacity-70">
                  {sourceID ? m.bt_source_config({ id: sourceID }) : activeTab === 'config.local.yml'
                          ? m.local_config_desc()
                          : m.global_config_desc()}
                </p>
              </div>
              <label for="config-drawer" class="link link-primary cursor-pointer">{m.full_config()}</label>
            </div>
            <CodeMirror bind:this={editor} change={onTextChange} {theme} editable={configReady} debounce_msecs={0} class="flex-1 h-full"/>
            {#if changes || (sourceConfig && separateStrat !== sourceSeparate)}
              <details class="mt-3" open>
                <summary class="cursor-pointer font-medium">{m.bt_config_changes()}</summary>
                {#if sourceConfig && separateStrat !== sourceSeparate}
                  <p class="mt-2 text-sm">{m.bt_separate_policies()}: {sourceSeparate ? m.yes() : m.no()} → {separateStrat ? m.yes() : m.no()}</p>
                {/if}
                {#if changes}
                  <div class="mt-2 max-h-64 overflow-auto font-mono text-xs whitespace-pre-wrap break-all">
                    {#each changes.before as line}<div class="text-error">− {line}</div>{/each}
                    {#each changes.after as line}<div class="text-success">+ {line}</div>{/each}
                  </div>
                {/if}
              </details>
            {/if}
            <div class="flex flex-wrap gap-x-6 gap-y-2 my-4">
              <label class="flex items-center gap-2"><input type="checkbox" class="checkbox checkbox-sm" bind:checked={separateStrat}/> {m.bt_separate_policies()}</label>
              <label class="flex items-center gap-2"><input type="checkbox" class="checkbox checkbox-sm" bind:checked={useGrid}/> {m.bt_run_grid()}</label>
            </div>
            {#if useGrid}
              <label class="block">
                <span class="text-sm">{m.bt_grid_parameters()}</span>
                <textarea class="textarea w-full font-mono mt-1" rows="4" bind:value={gridText}
                  placeholder={'{"lookback": [10, 20], "threshold": [0.2, 0.4]}'}></textarea>
              </label>
              <p class="text-sm opacity-70 mt-1">{m.bt_grid_limit()}</p>
            {/if}
            {#if configReady && Array.isArray(catalog?.factor_strategies)}
              <details class="mt-4 overflow-hidden rounded-lg border border-base-300" bind:open={factorsOpen}>
                <summary class="cursor-pointer bg-base-200 px-4 py-3 text-sm font-semibold">{m.factor_params_title()}</summary>
                <FactorParameters definitions={catalog.factor_strategies} policies={currentFactors?.policies ?? null}
                  loading={!currentFactors} saving={savingFactors}
                  error={currentFactors?.error || (factorEditStale ? m.factor_params_stale() : '')} edit={editFactorParams} />
              </details>
            {/if}
            <p class="text-sm opacity-70 mt-3">{m.catalog_factor_hint()}</p>
            {#if draftNotice}<p class="mt-2 text-sm" role="status">{draftNotice}</p>{/if}
            {#if draftSource}
              <dl class="mt-2 space-y-1 text-sm">
                {#if draftSource.task_id}
                  <div><dt class="inline"><a class="link" href={localizeHref(`${resolve('/(dev)/tasks')}?id=${draftSource.task_id}`)}>{m.research_source_task({ id: String(draftSource.task_id) })}</a></dt>
                    <dd class="inline font-mono text-xs">{draftSource.trial_id}</dd></div>
                {/if}
                <div><dt class="inline">{m.time_range()}</dt>
                  <dd class="inline">{draftDate(draftSource.start_ms)} → {draftDate(draftSource.end_ms)}</dd>
                </div>
                <div><dt class="inline">{m.bt_data_source()}</dt>
                  <dd class="inline break-all">{[researchEvidence(draftSource.data_source), draftSource.pair, draftSource.timeframe].filter(Boolean).join(' · ') || '—'}</dd>
                </div>
              </dl>
            {/if}
            <section class="mt-4 rounded-lg bg-base-200 p-4" aria-label={m.preflight_static()}>
              <div class="flex items-center justify-between gap-3">
                <h3 class="font-semibold">{m.preflight_static()}</h3>
                <button class="btn btn-outline btn-sm" disabled={checking} onclick={checkConfig}>{m.preflight_check()}</button>
              </div>
              {#if checkError}<p class="text-error mt-3" role="alert">{checkError}</p>{/if}
              {#if inspection}
                {#if checkedDraft !== currentDraft}
                  <p class="text-warning mt-3" role="status">{m.preflight_stale()}</p>
                {:else}
                  <p class="text-success mt-3" role="status">{m.preflight_passed()}</p>
                  <div class="flex gap-2 mt-2 flex-wrap">
                    {#each inspection.engines as engine (engine)}<span class="badge badge-outline">{engine}</span>{/each}
                    {#if inspection.execution_mode}<span class="badge">{inspection.execution_mode}</span>{/if}
                  </div>
                  <div class="mt-3 space-y-1">
                    <h4 class="font-medium">{m.research_coverage()}</h4>
                    {#if !inspection.data_checked}<p class="text-sm text-warning">{m.research_coverage_partial()}</p>
                    {:else if !inspection.data_coverage?.some(row => row.gaps?.length)}<p class="text-sm">{m.research_coverage_ok()}</p>{/if}
                    {#each inspection.data_coverage ?? [] as row (`${row.pair}:${row.timeframe}`)}
                      {#if row.gaps?.length}
                        <details class="text-sm">
                          <summary class="cursor-pointer">{row.pair} · {row.timeframe} · {row.gaps.length}</summary>
                          <ul class="ml-4 space-y-1">
                            {#each row.gaps as [start, end] (start)}
                              <li>{fmtDateStr(start, undefined, $displayTimezone)} – {fmtDateStr(end, undefined, $displayTimezone)}
                                <a class="link link-primary ml-2" href={localizeHref(`/data/item?id=${row.sid}&download=1&${dataSearch({
                                  sid: row.sid, exchange: row.exchange, market: row.market, timeframe: row.timeframe, start_ms: start, end_ms: end
                                })}`)}>{m.research_gap()}</a>
                              </li>
                            {/each}
                          </ul>
                        </details>
                      {:else if row.unchecked}
                        <p class="text-sm">{row.pair} · {row.timeframe} · —</p>
                      {/if}
                    {/each}
                  </div>
                  <div class="overflow-auto mt-3"><table class="table table-sm">
                    <thead><tr><th>{m.result_engine()}</th><th>{m.result_strategy_id()}</th><th>{m.result_account_id()}</th><th>{m.timeframe()}</th></tr></thead>
                    <tbody>{#each inspection.strategies as strategy, strategyIndex (strategyIndex)}
                      <tr><td>{strategy.engine}</td><td>{strategy.id}</td><td>{strategy.account || '-'}</td><td>{strategy.timeframe || '-'}</td></tr>
                    {/each}</tbody>
                  </table></div>
                  <details class="mt-3"><summary class="cursor-pointer">{m.preflight_resolved()}</summary>
                    <pre class="text-xs overflow-auto max-h-80 mt-2">{JSON.stringify(inspection.strategies, null, 2)}</pre>
                  </details>
                  <details class="mt-3"><summary class="cursor-pointer">{m.preflight_origins()}</summary>
                    <div class="overflow-auto"><table class="table table-xs"><tbody>
                      {#each Object.entries(inspection.origins) as [field, origin] (field)}<tr><td>{field}</td><td>{origin.Kind}</td><td>{origin.Source}</td></tr>{/each}
                    </tbody></table></div>
                  </details>
                  <details class="mt-3"><summary class="cursor-pointer">{m.preflight_effective()}</summary>
                    <pre class="text-xs overflow-auto max-h-96 mt-2">{inspection.effective_config}</pre>
                  </details>
                {/if}
              {/if}
            </section>
          </div>

          <div class="flex gap-4 fixed bottom-0 left-0 right-0 p-2 w-[100%] bg-base-100 flex justify-center">
            <button class="btn btn-primary w-[50%]" disabled={disableMainBtn || submitting || savingFactors || !configText} onclick={clickBacktest}>{useGrid ? m.bt_run_grid() : m.start_backtest()}</button>
          </div>
        </div>
      </div>
    </div>
  </div>

  <div class="drawer-side">
    <label for="config-drawer" aria-label="close sidebar" class="drawer-overlay"></label>
    <div class="bg-base-200 min-h-full w-2/3 p-4">
      <AllConfig />
    </div>
  </div>
</div>
