<script lang="ts">
	import { displayTimezone } from '$lib/stores/timezone';
	import * as m from '$lib/paraglide/messages';
	import { getAccApi, postAccApi } from '$lib/netio';
	import { parseInputTime } from '$lib/dateutil';
	import { acc } from '$lib/dash/store';
	import { holdsRole } from '$lib/dash/roles';
	import PrivateExchangeData from '$lib/dash/PrivateExchangeData.svelte';
	import { PageHeader, Panel } from '$lib/ui';

	let currentTool = $state('download_history');
	let searchData = $state({
		source: 'order',
		startTime: '',
		endTime: '',
		downloadId: ''
	});
	let response = $state('');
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
		{ value: 'income', label: 'income' },
		{ value: 'order', label: 'order' },
		{ value: 'trade', label: 'trade' }
	];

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
			response = JSON.stringify(rsp, null, 2);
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
			const rsp = await getAccApi('/trade_download', data);
			response = JSON.stringify(rsp, null, 2);
		} finally {
			busy = false;
		}
	}

	function switchTool(tool: string) {
		currentTool = tool;
		response = '';
		fieldError = undefined;
		searchData = {
			source: 'order',
			startTime: '',
			endTime: '',
			downloadId: ''
		};
	}
</script>

<PrivateExchangeData>
	<div class="bb-page bb-page-narrow">
		<PageHeader title={m.tools()}>
			<div class="tabs tabs-border" role="tablist" aria-label={menuItems[0].title}>
				{#each menuItems as menuItem (menuItem.title)}
					{#each menuItem.children as child (child.id)}
						<button
							type="button"
							role="tab"
							class="tab"
							class:tab-active={currentTool === child.id}
							aria-selected={currentTool === child.id}
							onclick={() => switchTool(child.id)}>{child.text}</button
						>
					{/each}
				{/each}
			</div>
		</PageHeader>

		{#if currentTool === 'download_history'}
			<Panel title={m.download_history()}>
				<form
					class="flex flex-col gap-4"
					onsubmit={(event) => {
						event.preventDefault();
						downloadHistory();
					}}
				>
					<p class="max-w-prose text-[0.8125rem] bb-muted">{m.dash_tool_download_desc()}</p>
					<div class="grid gap-x-4 gap-y-3 sm:grid-cols-2 lg:grid-cols-3">
						<label class="flex flex-col gap-1 text-sm">
							<span class="bb-muted">{m.dash_tool_source()}</span>
							<select class="select select-sm w-full" bind:value={searchData.source}>
								{#each sourceTypes as type (type.value)}
									<option value={type.value}>{type.label}</option>
								{/each}
							</select>
						</label>
						<label class="flex flex-col gap-1 text-sm">
							<span class="bb-muted">{m.start_time()} ({$displayTimezone})</span>
							<input
								type="text"
								class="input input-sm w-full"
								bind:value={searchData.startTime}
								placeholder="20231012"
								aria-invalid={fieldError === 'time' ? 'true' : undefined}
							/>
						</label>
						<label class="flex flex-col gap-1 text-sm">
							<span class="bb-muted">{m.end_time()} ({$displayTimezone})</span>
							<input
								type="text"
								class="input input-sm w-full"
								bind:value={searchData.endTime}
								placeholder="20231112"
								aria-invalid={fieldError === 'time' ? 'true' : undefined}
							/>
						</label>
						{#if fieldError === 'time'}
							<p class="text-xs text-error sm:col-span-2 lg:col-span-3" role="alert">
								{m.invalid_input_time()}
							</p>
						{/if}
					</div>
					<div class="flex justify-end">
						<button type="submit" class="btn btn-sm btn-primary" disabled={busy || !canStart}>
							{#if busy}<span class="loading loading-spinner loading-xs" aria-hidden="true"
								></span>{/if}
							{m.download()}
						</button>
					</div>
				</form>
			</Panel>
		{:else if currentTool === 'download_result'}
			<Panel title={m.get_download_result()}>
				<form
					class="flex flex-col gap-4"
					onsubmit={(event) => {
						event.preventDefault();
						getDownloadResult();
					}}
				>
					<p class="max-w-prose text-[0.8125rem] bb-muted">{m.dash_tool_result_desc()}</p>
					<div class="grid gap-x-4 gap-y-3 sm:grid-cols-2 lg:grid-cols-3">
						<label class="flex flex-col gap-1 text-sm">
							<span class="bb-muted">{m.dash_tool_source()}</span>
							<select class="select select-sm w-full" bind:value={searchData.source}>
								{#each sourceTypes as type (type.value)}
									<option value={type.value}>{type.label}</option>
								{/each}
							</select>
						</label>
						<label class="flex flex-col gap-1 text-sm lg:col-span-2">
							<span class="bb-muted">{m.download_id()}</span>
							<input
								type="text"
								class="input input-sm w-full font-mono"
								bind:value={searchData.downloadId}
								aria-invalid={fieldError === 'id' ? 'true' : undefined}
							/>
							{#if fieldError === 'id'}
								<span class="text-xs text-error" role="alert">{m.dash_tool_id_required()}</span>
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
				<pre
					class="max-h-[60vh] overflow-auto p-4 font-mono text-xs whitespace-pre-wrap wrap-anywhere"
					aria-live="polite">{response}</pre>
			</Panel>
		{/if}
	</div>
</PrivateExchangeData>
