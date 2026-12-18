<script lang="ts">
	import { displayTimezone } from '$lib/stores/timezone';
	import PrivateExchangeData from '$lib/dash/PrivateExchangeData.svelte';
	import * as m from '$lib/paraglide/messages';
	import { getAccApi } from '$lib/netio';
	import { alerts } from '$lib/stores/alerts';
	import { fmtDateStr, parseInputTime } from '$lib/dateutil';
	import { acc } from '$lib/dash/store';
	import { PageHeader, Panel, EmptyState, Kpi, FilterBar, Skeleton, Tip, Trunc } from '$lib/ui';
	import { fmtAmount } from '$lib/common';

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
	let stats = $state({ load: false, startMS: 0, stopMS: 0 });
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
			? baseIncomeTypes.filter((type) => type.value !== 'REFERRAL_KICKBACK')
			: baseIncomeTypes
	);

	async function loadData() {
		const startTime = parseInputTime(searchData.startTime);
		if (Number.isNaN(startTime)) {
			timeError = true;
			return;
		}
		timeError = false;
		const data = {
			type: searchData.intype,
			symbol: searchData.symbol || undefined,
			start_ms: startTime || undefined,
			limit: parseInt(searchData.limit)
		};

		const account = $acc;
		loading = true;
		const rsp = await getAccApi('/incomes', data).finally(() => {
			loading = false;
		});
		if ($acc !== account) return;
		loadError = rsp.code === 200 ? '' : rsp.msg || m.wp15_private_data_unavailable();
		if (rsp.code !== 200) {
			alerts.error(rsp.msg || m.wp15_private_data_unavailable());
			return;
		}
		let res = [...(rsp.items ?? [])];
		rawCount = res.length;
		searched = true;

		stats.startMS = 0;
		stats.stopMS = 0;
		stats.load = false;
		if (searchData.account) {
			res = res.filter((it) => it.info === searchData.account);
		}
		if (res.length) {
			stats.startMS = res[0].time;
			stats.stopMS = res[res.length - 1].time;
			stats.load = true;
		}

		itemList = res;
	}
</script>

<PrivateExchangeData onReady={loadData} title={m.rebate()}>
	<div class="bb-page">
		<PageHeader title={m.rebate()} />

		<Panel>
			<FilterBar onsubmit={loadData} busy={loading} submitLabel={m.search()}>
				<label>
					<span>{m.income_type()}</span>
					<select class="select select-sm" bind:value={searchData.intype}>
						{#each incomeTypes as type (type.value)}
							<option value={type.value}>{type.label}</option>
						{/each}
					</select>
				</label>
				<label>
					<span>{m.symbol()}</span>
					<input type="text" class="input input-sm w-36" bind:value={searchData.symbol} />
				</label>
				<label>
					<span>{m.start_time()} ({$displayTimezone})</span>
					<input
						type="text"
						class="input input-sm w-36"
						placeholder="YYYYMMDD"
						bind:value={searchData.startTime}
						aria-invalid={timeError ? 'true' : undefined}
						aria-describedby={timeError ? 'rebate-time-err' : undefined}
					/>
				</label>
				<label>
					<span>{m.limit()}</span>
					<input
						type="number"
						class="input input-sm w-20"
						min="1"
						max="1000"
						title={m.rebate_limit_hint()}
						bind:value={searchData.limit}
					/>
				</label>
				<label>
					<span class="inline-flex items-center gap-1"
						>{m.account()}<Tip text={m.dash_rebate_account_hint()} /></span
					>
					<input type="text" class="input input-sm w-36" bind:value={searchData.account} />
				</label>
				{#if timeError}
					<span id="rebate-time-err" class="basis-full text-xs text-error" role="alert"
						>{m.invalid_input_time()}</span
					>
				{/if}
			</FilterBar>
		</Panel>

		{#if stats.load}
			<div class="bb-kpis">
				<Kpi
					label={m.count()}
					value={itemList.length.toLocaleString()}
					sub={m.dash_rebate_raw_count({ count: rawCount })}
				/>
				<Kpi label={m.total()}>
					{#if assetTotals.length}
						<span class="flex flex-col text-base">
							{#each assetTotals as [asset, sum] (asset)}
								<span
									><span class:up={sum > 0} class:down={sum < 0}>{fmtAmount(sum, 6, 2)}</span>
									<span class="text-xs font-normal bb-muted">{asset}</span></span
								>
							{/each}
						</span>
					{:else}-{/if}
				</Kpi>
				<Kpi compact label={m.rebate_kpi_range()}>
					<span
						>{m.rebate_range_from_to({
							start: fmtDateStr(stats.startMS, 'YYYY-MM-DD', $displayTimezone),
							end: fmtDateStr(stats.stopMS, 'YYYY-MM-DD', $displayTimezone)
						})}</span
					>
				</Kpi>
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
								<th title={m.dash_rebate_account_hint()}>{m.account()}</th>
								<th>{m.trade_id()}</th>
							</tr>
						</thead>
						<tbody>
							{#each itemList as item, i (`${item.tranId}-${i}`)}
								<tr>
									<td class="whitespace-nowrap"
										><Trunc text={item.tranId} mono copy max="12rem" /></td
									>
									<td class="whitespace-nowrap">{item.symbol}</td>
									<td class="num" class:up={item.income > 0} class:down={item.income < 0}
										>{fmtAmount(item.income, 8, 2)}</td
									>
									<td>{item.asset}</td>
									<td class="whitespace-nowrap" title={m.rebate_col_time_ms({ ts: item.time })}
										>{fmtDateStr(item.time, undefined, $displayTimezone)}</td
									>
									<td class="max-w-56 wrap-anywhere">{item.info}</td>
									<td class="whitespace-nowrap"
										><Trunc text={item.tradeId} mono copy max="12rem" /></td
									>
								</tr>
							{/each}
						</tbody>
					</table>
				</div>
			{:else if loading}
				<div class="p-4"><Skeleton variant="rows" rows={5} cols={6} /></div>
			{:else if loadError}
				<EmptyState
					tone="error"
					title={m.wp15_private_data_unavailable()}
					description={loadError === m.wp15_private_data_unavailable() ? undefined : loadError}
				>
					<button type="button" class="btn btn-sm" onclick={loadData}>{m.refresh()}</button>
				</EmptyState>
			{:else}
				<EmptyState title={m.dash_rebate_empty_title()} description={m.dash_rebate_empty_desc()} />
			{/if}
		</Panel>
	</div>
</PrivateExchangeData>
