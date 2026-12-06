<script lang="ts">
  import { displayTimezone } from '$lib/stores/timezone';
  import PrivateExchangeData from '$lib/dash/PrivateExchangeData.svelte';
  import * as m from '$lib/paraglide/messages';
  import { getAccApi } from '$lib/netio';
  import { alerts } from '$lib/stores/alerts';
  import { fmtDateStr, parseInputTime } from '$lib/dateutil';
  import { acc } from '$lib/dash/store';
  import { PageHeader, Panel, EmptyState, Kpi } from '$lib/ui';

  interface Income {
    tranId: string;
    symbol: string;
    income: number;
    asset: string;
    time: number;
    info: string;
    tradeId: string;
  }

  let searchData = $state({
    intype: 'REALIZED_PNL',
    symbol: '',
    startTime: '',
    limit: '30',
    account: ''
  });

  let itemList = $state<Income[]>([]);
  let stats = $state({
    load: false,
    startMS: 0,
    stopMS: 0,
    num: '0',
    assets: ''
  });
  let loading = $state(false);
  let searched = $state(false);
  let timeError = $state(false);
  let rawCount = $state(0);
  let loadError = $state('');
  const assetTotals = $derived.by(() => {
    const data: Record<string, number> = {};
    for (const it of itemList) data[it.asset] = (data[it.asset] || 0) + it.income;
    return Object.entries(data);
  });

  const baseIncomeTypes = [
    { value: 'REALIZED_PNL', label: m.realized_pnl() },
    { value: 'FUNDING_FEE', label: m.funding_fee() },
    { value: 'COMMISSION', label: m.commission() },
    { value: 'REFERRAL_KICKBACK', label: m.referral_kickback() },
    { value: 'COMMISSION_REBATE', label: m.commission_rebate() }
  ];

  // Filter out REFERRAL_KICKBACK for spot markets
  const incomeTypes = $derived(
    $acc.market === 'spot'
      ? baseIncomeTypes.filter(type => type.value !== 'REFERRAL_KICKBACK')
      : baseIncomeTypes
  );

  function calcAssets(items: Income[]): string {
    const data: Record<string, number> = {};
    items.forEach(it => {
      data[it.asset] = (data[it.asset] || 0) + it.income;
    });
    return Object.entries(data)
      .map(([k, v]) => `${k}: ${v.toFixed(8)}`)
      .join('   ');
  }

  async function loadData() {
    const startTime = parseInputTime(searchData.startTime);
    if (Number.isNaN(startTime)) {
      timeError = true;
      return;
    }
    timeError = false;
    const data = {
      intype: searchData.intype,
      symbol: searchData.symbol,
      startTime,
      limit: parseInt(searchData.limit)
    };

    const account = $acc;
    loading = true;
    const rsp = await getAccApi('/incomes', data).finally(() => { loading = false; });
    if ($acc !== account) return;
    loadError = rsp.code === 200 ? '' : rsp.msg || m.wp15_private_data_unavailable();
    if (rsp.code !== 200) {
      alerts.error(rsp.msg || m.wp15_private_data_unavailable());
      return;
    }
    let res = [...(rsp.data ?? [])];
    const orgNum = res.length;
    rawCount = orgNum;
    searched = true;

    // Reset stats
    stats.startMS = 0;
    stats.stopMS = 0;
    stats.num = '0';
    stats.assets = '';
    stats.load = false;
    if (res.length) {
      stats.startMS = res[0].time;
      stats.stopMS = res[res.length - 1].time;
      stats.load = true;
    }

    if (searchData.account) {
      res = res.filter(it => it.info === searchData.account);
    }

    stats.num = `${res.length} (原始: ${orgNum})`;
    if (res.length) {
      stats.startMS = res[0].time;
      stats.stopMS = res[res.length - 1].time;
      stats.assets = calcAssets(res);
    }

    itemList = res;
  }

</script>

<PrivateExchangeData onReady={loadData}>
<div class="bb-page">
  <PageHeader title={m.rebate()} />

  <Panel title={m.dash_rebate_filters()}>
    <form class="flex flex-col gap-4" onsubmit={(event) => { event.preventDefault(); loadData(); }}>
      <div class="grid gap-x-4 gap-y-3 sm:grid-cols-2 lg:grid-cols-3 xl:grid-cols-5">
        <label class="flex flex-col gap-1 text-sm">
          <span class="bb-muted">{m.income_type()}</span>
          <select class="select select-sm w-full" bind:value={searchData.intype}>
            {#each incomeTypes as type}
              <option value={type.value}>{type.label}</option>
            {/each}
          </select>
        </label>
        <label class="flex flex-col gap-1 text-sm">
          <span class="bb-muted">{m.symbol()}</span>
          <input type="text" class="input input-sm w-full" bind:value={searchData.symbol} />
        </label>
        <label class="flex flex-col gap-1 text-sm">
          <span class="bb-muted">{m.start_time()} ({$displayTimezone})</span>
          <input type="text" class="input input-sm w-full" placeholder="20231012" bind:value={searchData.startTime}
            aria-invalid={timeError ? 'true' : undefined} />
          {#if timeError}<span class="text-xs text-error" role="alert">{m.invalid_input_time()}</span>{/if}
        </label>
        <label class="flex flex-col gap-1 text-sm">
          <span class="bb-muted">{m.limit()}</span>
          <input type="number" class="input input-sm w-full" bind:value={searchData.limit} />
        </label>
        <label class="flex flex-col gap-1 text-sm">
          <span class="bb-muted">{m.account()}</span>
          <input type="text" class="input input-sm w-full" bind:value={searchData.account} />
          <span class="text-xs bb-subtle">{m.dash_rebate_account_hint()}</span>
        </label>
      </div>
      <div class="flex justify-end">
        <button type="submit" class="btn btn-sm btn-primary" disabled={loading}>
          {#if loading}<span class="loading loading-spinner loading-xs" aria-hidden="true"></span>{/if}
          {m.search()}
        </button>
      </div>
    </form>
  </Panel>

  {#if stats.load}
    <div class="bb-kpis">
      <Kpi label={m.count()} value={itemList.length.toLocaleString()} sub={m.dash_rebate_raw_count({ count: rawCount })} />
      <Kpi label={m.total()}>
        {#if assetTotals.length}
          <span class="flex flex-col text-base">
            {#each assetTotals as [asset, sum] (asset)}
              <span><span class:up={sum > 0} class:down={sum < 0}>{sum.toFixed(8)}</span> <span class="text-xs font-normal bb-muted">{asset}</span></span>
            {/each}
          </span>
        {:else}-{/if}
      </Kpi>
      <Kpi compact label={m.start_time()}><span>{fmtDateStr(stats.startMS, undefined, $displayTimezone)}</span></Kpi>
      <Kpi compact label={m.end_time()}><span>{fmtDateStr(stats.stopMS, undefined, $displayTimezone)}</span></Kpi>
    </div>
  {/if}

  <Panel title={m.dash_rebate_records()} count={searched ? itemList.length : undefined} flush>
    {#if itemList.length}
      <div class="bb-scroll-x max-h-[70vh] overflow-auto">
        <table class="table table-sm table-pin-rows">
          <thead>
            <tr>
              <th>ID</th>
              <th>{m.symbol()}</th>
              <th class="num">{m.amount()}</th>
              <th>{m.asset()}</th>
              <th>{m.time()} ({$displayTimezone})</th>
              <th class="num">{m.timestamp()}</th>
              <th>{m.account()}</th>
              <th>{m.trade_id()}</th>
            </tr>
          </thead>
          <tbody>
            {#each itemList as item}
              <tr>
                <td class="font-mono text-xs whitespace-nowrap">{item.tranId}</td>
                <td class="whitespace-nowrap">{item.symbol}</td>
                <td class="num" class:up={item.income > 0} class:down={item.income < 0}>{item.income}</td>
                <td>{item.asset}</td>
                <td class="whitespace-nowrap">{fmtDateStr(item.time, undefined, $displayTimezone)}</td>
                <td class="num bb-subtle">{item.time}</td>
                <td class="max-w-56 wrap-anywhere">{item.info}</td>
                <td class="font-mono text-xs whitespace-nowrap">{item.tradeId}</td>
              </tr>
            {/each}
          </tbody>
        </table>
      </div>
    {:else if loading}
      <p class="flex items-center gap-2 p-4 text-[0.8125rem] bb-muted" role="status">
        <span class="loading loading-spinner loading-xs" aria-hidden="true"></span>{m.loading()}
      </p>
    {:else if loadError}
      <EmptyState tone="error" title={m.wp15_private_data_unavailable()}
        description={loadError === m.wp15_private_data_unavailable() ? undefined : loadError}>
        <button type="button" class="btn btn-sm" onclick={loadData}>{m.refresh()}</button>
      </EmptyState>
    {:else}
      <EmptyState title={m.dash_rebate_empty_title()} description={m.dash_rebate_empty_desc()} />
    {/if}
  </Panel>
</div>
</PrivateExchangeData>
