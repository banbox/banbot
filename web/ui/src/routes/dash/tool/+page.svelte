<script lang="ts">
	import { tabKeys } from '$lib/ui/a11y';
	import { displayTimezone } from '$lib/stores/timezone';
	import * as m from '$lib/paraglide/messages';
	import { getAccApi, postAccApi } from '$lib/netio';
	import { parseInputTime } from '$lib/dateutil';
	import { acc } from '$lib/dash/store';
	import { holdsRole } from '$lib/dash/roles';
	import PrivateExchangeData from '$lib/dash/PrivateExchangeData.svelte';
	import { alerts } from '$lib/stores/alerts';
	import { CopyButton, EmptyState, PageHeader, Panel } from '$lib/ui';

	let currentTool = $state('download_history');
	let searchData = $state({
		source: 'order',
		startTime: '',
		endTime: '',
		downloadId: ''
	});
	let response = $state<Record<string, unknown> | null>(null);
	const responseText = $derived(response ? JSON.stringify(response, null, 2) : '');
	const responseFailed = $derived(response !== null && response.code !== 200);
	let busy = $state(false);
	// starting a download needs the operate role; reading a result does not
	const canStart = $derived(holdsRole($acc.role, 'operate'));
	let fieldError = $state<'time' | 'id'>();

	const menuItems = [
		{
			title: m.trade_history(),
			children: [
				{ id: 'download_history', text: m.download_history() },
				{ id: 'download_result', text: m.get_download_result() }
			]
		}
	];
	const sourceTypes = [
		{ value: 'income', label: m.tool_source_income(), tip: m.tool_source_income_tip() },
		{ value: 'order', label: m.tool_source_order(), tip: m.tool_source_order_tip() },
		{ value: 'trade', label: m.tool_source_trade(), tip: m.tool_source_trade_tip() }
	];

	/** The id of a freshly started download; the field name differs between robot versions */
	function downloadIdOf(rsp: Record<string, unknown>): string {
		const data = (rsp.data ?? {}) as Record<string, unknown>;
		const raw = rsp.id ?? rsp.download_id ?? data.id ?? data.download_id;
		return raw === undefined || raw === null ? '' : String(raw);
	}

	async function downloadHistory() {
		if (busy) return;
		const start = parseInputTime(searchData.startTime);
		const end = parseInputTime(searchData.endTime);
		if (!start || !end || start >= end) {
			fieldError = 'time';
			return;
		}
		fieldError = undefined;
		const data = {
			source: searchData.source,
			start_time: String(start),
			end_time: String(end)
		};
		busy = true;
		try {
			const rsp = await postAccApi('/start_trade_download', data);
			response = rsp;
			const id = rsp.code === 200 ? downloadIdOf(rsp) : '';
			if (id) {
				searchData.downloadId = id;
				alerts.success(m.tool_submitted({ id }));
			}
		} finally {
			busy = false;
		}
	}

	async function getDownloadResult() {
		if (busy) return;
		if (!searchData.downloadId.trim()) {
			fieldError = 'id';
			return;
		}
		fieldError = undefined;
		const data = {
			source: searchData.source,
			id: searchData.downloadId
		};
		busy = true;
		try {
			response = await getAccApi('/trade_download', data);
		} finally {
			busy = false;
		}
	}

	// switching tabs keeps the typed values: the download id of step one feeds step two
	function switchTool(tool: string) {
		currentTool = tool;
		response = null;
		fieldError = undefined;
	}
</script>

<PrivateExchangeData title={m.nav_trade_history_dl()}>
	<div class="bb-page bb-page-narrow">
		<PageHeader title={m.nav_trade_history_dl()} description={m.tool_desc()}>
			<div class="tabs tabs-border" role="tablist" use:tabKeys aria-label={menuItems[0].title}>
				{#each menuItems[0].children as child (child.id)}
					<button
						type="button"
						role="tab"
						class="tab"
						class:tab-active={currentTool === child.id}
						aria-selected={currentTool === child.id}
						onclick={() => switchTool(child.id)}>{child.text}</button
					>
				{/each}
			</div>
		</PageHeader>

		{#snippet sourceField()}
			<label class="flex flex-col gap-1 text-[0.8125rem]">
				<span class="bb-muted">{m.dash_tool_source()}</span>
				<select class="select select-sm w-full" bind:value={searchData.source}>
					{#each sourceTypes as type (type.value)}
						<option value={type.value} title={type.tip}>{type.label}</option>
					{/each}
				</select>
			</label>
		{/snippet}

		{#if currentTool === 'download_history'}
			<Panel>
				<form
					class="flex flex-col gap-4"
					onsubmit={(event) => {
						event.preventDefault();
						downloadHistory();
					}}
				>
					<div class="grid gap-x-4 gap-y-3 sm:grid-cols-2 lg:grid-cols-3">
						{@render sourceField()}
						<label class="flex flex-col gap-1 text-[0.8125rem]">
							<span class="bb-muted">{m.start_time()} ({$displayTimezone})</span>
							<input
								type="text"
								class="input input-sm w-full"
								bind:value={searchData.startTime}
								placeholder="YYYYMMDD"
								title={m.tool_time_hint()}
								aria-invalid={fieldError === 'time' ? 'true' : undefined}
								aria-describedby={fieldError === 'time' ? 'tool-time-err' : undefined}
							/>
						</label>
						<label class="flex flex-col gap-1 text-[0.8125rem]">
							<span class="bb-muted">{m.end_time()} ({$displayTimezone})</span>
							<input
								type="text"
								class="input input-sm w-full"
								bind:value={searchData.endTime}
								placeholder="YYYYMMDD"
								title={m.tool_time_hint()}
								aria-invalid={fieldError === 'time' ? 'true' : undefined}
								aria-describedby={fieldError === 'time' ? 'tool-time-err' : undefined}
							/>
						</label>
						<p class="text-xs bb-subtle sm:col-span-2 lg:col-span-3">{m.tool_time_hint()}</p>
						{#if fieldError === 'time'}
							<p
								id="tool-time-err"
								class="text-xs text-error sm:col-span-2 lg:col-span-3"
								role="alert"
							>
								{m.invalid_input_time()}
							</p>
						{/if}
					</div>
					<div class="flex items-center justify-end gap-3">
						{#if !canStart}
							<span class="text-xs bb-muted">{m.tool_need_operate()}</span>
						{/if}
						<button
							type="submit"
							class="btn btn-sm btn-primary"
							disabled={busy || !canStart}
							title={canStart ? undefined : m.dash_settings_readonly()}
						>
							{#if busy}<span class="loading loading-spinner loading-xs" aria-hidden="true"
								></span>{/if}
							{m.download()}
						</button>
					</div>
				</form>
			</Panel>
		{:else if currentTool === 'download_result'}
			<Panel>
				<form
					class="flex flex-col gap-4"
					onsubmit={(event) => {
						event.preventDefault();
						getDownloadResult();
					}}
				>
					<div class="grid gap-x-4 gap-y-3 sm:grid-cols-2 lg:grid-cols-3">
						{@render sourceField()}
						<label class="flex flex-col gap-1 text-[0.8125rem] lg:col-span-2">
							<span class="bb-muted">{m.download_id()}</span>
							<input
								type="text"
								class="input input-sm w-full font-mono"
								bind:value={searchData.downloadId}
								aria-invalid={fieldError === 'id' ? 'true' : undefined}
								aria-describedby={fieldError === 'id' ? 'tool-id-err' : undefined}
							/>
							{#if fieldError === 'id'}
								<span id="tool-id-err" class="text-xs text-error" role="alert"
									>{m.dash_tool_id_required()}</span
								>
							{/if}
						</label>
					</div>
					<div class="flex justify-end">
						<button type="submit" class="btn btn-sm btn-primary" disabled={busy}>
							{#if busy}<span class="loading loading-spinner loading-xs" aria-hidden="true"
								></span>{/if}
							{m.query()}
						</button>
					</div>
				</form>
			</Panel>
		{/if}

		{#if response}
			<Panel title={m.response()} flush>
				{#snippet actions()}
					{#if currentTool === 'download_history' && !responseFailed && searchData.downloadId}
						<button
							type="button"
							class="btn btn-ghost btn-xs"
							onclick={() => switchTool('download_result')}>{m.tool_view_result()}</button
						>
					{/if}
					<CopyButton text={responseText} size="xs" />
				{/snippet}
				{#if responseFailed}
					<EmptyState
						tone="error"
						compact
						title={m.live_operation_failed()}
						description={String(response.msg ?? response.code ?? '')}
					/>
				{/if}
				<pre
					class="max-h-[60vh] overflow-auto p-4 font-mono text-xs whitespace-pre-wrap wrap-anywhere"
					aria-live="polite">{responseText}</pre>
			</Panel>
		{/if}
	</div>
</PrivateExchangeData>
