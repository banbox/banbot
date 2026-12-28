<script lang="ts">
	import { trapFocus } from '$lib/ui/a11y';
	import { tabKeys } from '$lib/ui/a11y';
	import { DateTimeInput } from '$lib/ui';
	import { untrack } from 'svelte';
	import { getApi, postApi } from '$lib/netio';
	import SuggestTags from '$lib/SuggestTags.svelte';
	import { periods } from '$lib/common';
	import { alerts } from '$lib/stores/alerts';
	import type { SymbolView, MarketRef } from '$lib/dev/common';
	import { displayTimezone } from '$lib/stores/timezone';
	import { parseInputTime } from '$lib/dateutil';
	import { modals } from '$lib/stores/modals';
	import * as m from '$lib/paraglide/messages.js';
	import { site } from '$lib/stores/site';
	import CodeMirror from './CodeMirror.svelte';
	import Icon from '$lib/Icon.svelte';
	import { registerFormPrefill } from '$lib/agent/uibus';
	import { mapDownloadPrefill } from '$lib/agent/prefill';
	import PrefillNote from '$lib/agent/PrefillNote.svelte';

	let {
		show = $bindable(false),
		onTask,
		initialTab
	}: {
		show: boolean;
		onTask?: (id: number) => void;
		/** 每次打开抽屉时落在的标签；不传则保留上次所在的标签 */
		initialTab?: 'download' | 'export' | 'import' | 'purge' | 'correct';
	} = $props();

	// Markets of the runtime; a download, purge or correction works on one of them, named by label.
	let marketOptions = $state<MarketRef[]>([]);

	let editor: CodeMirror | null = $state(null);
	let activeTab = $state('download');
	let symbols = $state<string[]>([]);

	// 工具表单数据
	let form = $state({
		exportDir: '',
		market: '',
		symbols: [] as string[],
		periods: [] as string[],
		startTime: '',
		endTime: '',
		concurrency: 4,
		importDir: '',
		yamlConfig: `klines:
  - venue: 'binance'
    market: 'spot'
    timeframes: ['1m', '5m', '15m', '1h', '1d']
    time_range: '20240101-20250101'
    symbols: []
#adj_factors:
#  - venue: ''
#    market: ''
#    time_range: '20210101-20250101'
#    symbols: []
#calendars:
#  - venue: ''
#    market: ''
#    time_range: '20210101-20250101'`
	});

	// The assistant may open the download tab with a draft. It never presses Execute.
	let prefilled = $state(false);
	let restorePrefill = $state<() => void>();
	$effect(() =>
		registerFormPrefill('data_download', (fields) => {
			const mapped = mapDownloadPrefill(fields, {
				markets: marketOptions.map((item) => item.label),
				periods
			});
			if (!mapped.ok) return { applied: false, reason: mapped.reason, detail: mapped.detail };
			const before = { ...form, symbols: [...form.symbols], periods: [...form.periods] };
			const wasOpen = show,
				tab = activeTab;
			const next = mapped.values;
			setActiveTab('download');
			if (next.market !== undefined) form.market = next.market;
			if (next.symbols !== undefined) form.symbols = next.symbols;
			if (next.periods !== undefined) form.periods = next.periods;
			if (next.startTime !== undefined) form.startTime = next.startTime;
			if (next.endTime !== undefined) form.endTime = next.endTime;
			show = true;
			const restore = () => {
				Object.assign(form, before);
				setActiveTab(tab);
				show = wasOpen;
				prefilled = false;
			};
			prefilled = true;
			restorePrefill = restore;
			return { applied: true, detail: `filled ${mapped.fields.join(', ')}`, undo: restore };
		})
	);

	function setActiveTab(tab: string) {
		activeTab = tab;
		if (tab === 'export') {
			setTimeout(() => {
				if (editor) {
					editor.setValue('tmp.yml', form.yamlConfig);
				}
			}, 500);
		}
	}

	$effect(() => {
		if (show && initialTab) untrack(() => setActiveTab(initialTab));
	});

	$effect(() => {
		const market = form.market;
		if (!show) return;
		setTimeout(() => {
			symbols = [];
			loadAllSymbols(market);
		}, 0);
	});

	// pages through the symbol list (at most 5000 per page) until every symbol is read
	let symbolsSeq = 0;
	async function loadAllSymbols(market: string) {
		// a slow list of the previously chosen market must not replace the newer one
		const seq = ++symbolsSeq;
		const res: string[] = [];
		let cursor = '';
		for (;;) {
			const rsp = await getApi(`/dev/symbols`, { market, limit: 5000, cursor });
			if (seq !== symbolsSeq) return;
			if (Array.isArray(rsp.markets)) {
				marketOptions = rsp.markets;
				// a runtime with one market needs no choice
				if (!market && rsp.markets.length === 1) form.market = rsp.markets[0].label;
			}
			if (rsp.code != 200) {
				console.error(rsp);
				alerts.error(rsp.msg || 'get symbols failed');
				return;
			}
			(rsp.items ?? []).forEach((item: SymbolView) => res.push(item.symbol));
			cursor = rsp.next_cursor ?? '';
			if (!cursor) break;
		}
		if (res.length == 0) {
			alerts.warning('no local symbols found');
			return;
		}
		symbols = res;
	}

	async function handleExecute() {
		if ($site.heavyProgress > 0 && $site.heavyProgress < 1) {
			alerts.error(m.heavy_task_busy());
			return;
		}
		// a purge removes every stored bar of the timeframes, so only downloads take a range
		const usesTimeRange = activeTab === 'download';
		const startMs = usesTimeRange ? parseInputTime(form.startTime) : 0;
		const endMs = usesTimeRange ? parseInputTime(form.endTime) : 0;
		if (Number.isNaN(startMs) || Number.isNaN(endMs)) {
			alerts.error(m.invalid_input_time());
			return;
		}
		prefilled = false;
		// 构建请求参数
		// eslint-disable-next-line @typescript-eslint/no-explicit-any -- untyped JSON / server payload boundary
		let params: Record<string, any> = {
			action: activeTab,
			folder: activeTab === 'export' ? form.exportDir : form.importDir,
			market: form.market,
			pairs: form.symbols,
			periods: form.periods,
			startMs,
			endMs,
			concurrency: form.concurrency
		};

		if (activeTab === 'export') {
			// the editor reports changes debounced; take what is on screen now
			editor?.flushChanges();
			params.config = form.yamlConfig;
		}

		// 发送请求
		let rsp = await postApi('/dev/data_tools', params);
		if (rsp.code == 409) {
			const confirmMsg = m.confirm_run() + (rsp.msg || '');
			const confirmed = await modals.confirm(confirmMsg.replaceAll('\n', '<br>'));
			if (!confirmed) return;
			params.force = true;
			rsp = await postApi('/dev/data_tools', params);
		}
		if (rsp.code != 200) {
			console.error(rsp);
			alerts.error(rsp.msg || 'Operation failed');
			return;
		}
		if (typeof rsp.task_id === 'number') {
			onTask?.(rsp.task_id);
		} else {
			alerts.success('Started successfully, please check the logs');
		}
		show = false;
	}
</script>

{#snippet tab(key: string, text: string)}
	<button
		type="button"
		role="tab"
		class="tab"
		class:tab-active={activeTab === key}
		aria-selected={activeTab === key}
		onclick={() => setActiveTab(key)}>{text}</button
	>
{/snippet}

<div class="drawer drawer-end">
	<input
		id="tool-drawer"
		type="checkbox"
		class="drawer-toggle"
		tabindex="-1"
		aria-hidden="true"
		bind:checked={show}
	/>
	<div class="drawer-side z-[100]">
		<label for="tool-drawer" aria-hidden="true" class="drawer-overlay"></label>
		<div
			class="flex min-h-full w-[min(40rem,100vw)] flex-col border-l border-base-300 bg-base-100"
			role="dialog"
			aria-modal="true"
			aria-label={m.data_tools()}
			use:trapFocus={{ active: show, onEscape: () => (show = false) }}
		>
			<div class="bb-panel-head shrink-0">
				<h2 class="bb-panel-title">{m.data_tools()}</h2>
				<button
					type="button"
					class="btn btn-ghost btn-sm btn-square"
					aria-label={m.close()}
					title={m.close()}
					onclick={() => (show = false)}
				>
					<Icon name="x" class="size-4" />
				</button>
			</div>

			{#if $site.heavyProgress > 0 && $site.heavyProgress < 1}
				<div class="flex items-center gap-3 border-b border-base-300 px-4 py-2 text-[0.8125rem]">
					<span class="min-w-0 truncate">{$site.heavyName}</span>
					<progress
						class="progress progress-primary h-1 flex-1"
						value={$site.heavyProgress}
						max="1"
						aria-label={$site.heavyName || m.loading()}
					></progress>
					<span class="num bb-muted">{($site.heavyProgress * 100).toFixed(1)}%</span>
				</div>
			{/if}

			<div
				role="tablist"
				use:tabKeys
				class="tabs tabs-border shrink-0 border-b border-base-300 px-2"
			>
				{@render tab('download', m.download())}
				{@render tab('export', m.export_())}
				{@render tab('import', m.import_())}
				{@render tab('purge', m.purge())}
				{@render tab('correct', m.correct())}
			</div>

			<div class="flex flex-1 flex-col gap-3 p-4">
				{#if prefilled && activeTab === 'download'}
					<PrefillNote
						show={prefilled}
						onundo={restorePrefill}
						ondismiss={() => (prefilled = false)}
					/>
				{/if}
				{#if activeTab === 'export'}
					<label class="flex flex-col gap-1 text-sm">
						<span class="bb-muted">{m.export_dir()}</span>
						<input
							id="exportDir"
							type="text"
							class="input input-sm w-full"
							placeholder={m.tip_export_data_dir()}
							bind:value={form.exportDir}
						/>
					</label>

					<label class="flex flex-col gap-1 text-sm">
						<span class="bb-muted">{m.concurrency()}</span>
						<input
							id="concurrency"
							type="number"
							class="input input-sm w-32"
							bind:value={form.concurrency}
							min="1"
							max="30"
						/>
					</label>

					<div class="h-[25rem] overflow-hidden rounded border border-base-300">
						<CodeMirror bind:this={editor} change={(v) => (form.yamlConfig = v)} />
					</div>

					<p class="flex items-start gap-2 text-[0.8125rem] bb-muted">
						<Icon name="info" class="mt-0.5 size-4 shrink-0" />
						<span>{m.export_desc()}</span>
					</p>
				{/if}

				{#if activeTab === 'import'}
					<label class="flex flex-col gap-1 text-sm">
						<span class="bb-muted">{m.import_dir()}</span>
						<input
							id="importDir"
							type="text"
							class="input input-sm w-full"
							placeholder={m.tip_import_data_dir()}
							bind:value={form.importDir}
						/>
					</label>

					<label class="flex flex-col gap-1 text-sm">
						<span class="bb-muted">{m.concurrency()}</span>
						<input
							id="importConcurrency"
							type="number"
							class="input input-sm w-32"
							bind:value={form.concurrency}
							min="1"
							max="30"
						/>
					</label>

					<p class="flex items-start gap-2 text-[0.8125rem] bb-muted">
						<Icon name="info" class="mt-0.5 size-4 shrink-0" />
						<span>{m.import_desc()}</span>
					</p>
				{/if}

				{#if ['download', 'purge', 'correct'].includes(activeTab)}
					<div class="grid gap-x-4 gap-y-3 sm:grid-cols-2">
						<label class="flex flex-col gap-1 text-sm">
							<span class="bb-muted">{m.market()}</span>
							<select id="market" class="select select-sm w-full" required bind:value={form.market}>
								{#if marketOptions.length !== 1}<option value=""></option>{/if}
								{#each marketOptions as market (market.label)}
									<option value={market.label}
										>{market.label} · {market.data_venue}{market.type
											? ` · ${market.type}`
											: ''}</option
									>
								{/each}
							</select>
						</label>
					</div>

					<div class="flex flex-col gap-1 text-sm">
						<span class="bb-muted">{m.symbols_default_all()}</span>
						<SuggestTags bind:values={form.symbols} items={symbols} allowAny={true} />
					</div>
				{/if}

				{#if ['download', 'purge'].includes(activeTab)}
					<fieldset class="flex flex-col gap-1 text-sm">
						<legend class="bb-muted mb-1">{m.periods()}</legend>
						<div class="flex flex-wrap gap-x-4 gap-y-1.5">
							{#each periods as period, _i (_i)}
								<label class="flex cursor-pointer items-center gap-1.5">
									<input
										type="checkbox"
										class="checkbox checkbox-sm"
										bind:group={form.periods}
										value={period}
									/>
									<span>{period}</span>
								</label>
							{/each}
						</div>
						{#if activeTab === 'download'}
							<p class="text-xs bb-subtle">{m.timeframe_save_desc()}</p>
						{/if}
					</fieldset>
				{/if}

				{#if activeTab === 'purge'}
					<p class="flex items-start gap-2 text-[0.8125rem] text-error">
						<Icon name="info" class="mt-0.5 size-4 shrink-0" />
						<span>{m.purge_all_desc()}</span>
					</p>
				{/if}

				{#if activeTab === 'download'}
					<fieldset class="flex flex-col gap-1 text-sm">
						<legend class="bb-muted mb-1">{m.time_range()} ({$displayTimezone})</legend>
						<div class="grid gap-2 sm:grid-cols-2">
							<DateTimeInput
								class="input input-sm w-full"
								aria-label={m.start_time()}
								bind:value={form.startTime}
							/>
							<DateTimeInput
								class="input input-sm w-full"
								aria-label={m.end_time()}
								bind:value={form.endTime}
							/>
						</div>
					</fieldset>
				{/if}

				<div class="mt-auto flex justify-end border-t border-base-300 pt-3">
					<button
						type="button"
						class="btn btn-sm {activeTab === 'purge' ? 'btn-error' : 'btn-primary'}"
						onclick={handleExecute}
					>
						{m.execute()}
					</button>
				</div>
			</div>
		</div>
	</div>
</div>
