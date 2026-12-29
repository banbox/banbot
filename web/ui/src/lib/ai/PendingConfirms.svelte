<script lang="ts">
	/**
	 * AI 客户端发起的破坏性操作，等待本人在此批准。预览由服务端按目标的实际状态生成，
	 * 其中可能含模型或文件提供的文字，一律按纯文本显示。
	 */
	import { onMount } from 'svelte';
	import { page } from '$app/state';
	import * as m from '$lib/paraglide/messages.js';
	import { getApi, postApi } from '$lib/netio';
	import type { DevListConfirmsOutput } from '$lib/api.gen';
	import { Notice, Panel } from '$lib/ui';
	import { formatCountdown } from './connect';
	import { countPending, pendingConfirms } from './pending';

	type Item = NonNullable<DevListConfirmsOutput['items']>[number];

	let items = $state<Item[]>([]);
	let loaded = $state(false);
	let failed = $state(false);
	let rejected = $state(false);
	let busy = $state('');
	let now = $state(Date.now());

	// confirm_url 形如 /ai#confirm=<id>
	const wanted = $derived(new URLSearchParams(page.url.hash.slice(1)).get('confirm') ?? '');
	const gone = $derived(loaded && !!wanted && !items.some((i) => i.id === wanted));

	const titles: Record<string, () => string> = {
		apply_setup_config: m.cfm_tool_config,
		delete_bt_reports: m.cfm_tool_delete_reports,
		manage_strategy_file: m.cfm_tool_delete_file,
		run_data_maintenance: m.cfm_tool_data,
		start_deploy: m.cfm_tool_start_deploy,
		stop_deploy: m.cfm_tool_stop_deploy
	};

	// 已知字段的名称与固定顺序；其它字段按名称排序显示原始键名
	const labels: [string, () => string][] = [
		['file', m.ux3_cfm_file],
		['reports', m.ux3_cfm_reports],
		['data_dir', m.ux3_cfm_data_dir],
		['bytes', m.ux3_cfm_bytes],
		['lines', m.ux3_cfm_lines],
		['content_digest', m.ux3_cfm_digest]
	];
	const rank = (name: string) => {
		const i = labels.findIndex(([key]) => key === name);
		return i < 0 ? labels.length : i;
	};
	// 服务端每次返回的字段顺序可能不同，不固定顺序的话卡片会在每次轮询时跳动
	const fields = (preview: Item['preview']) =>
		Object.entries(preview ?? {}).sort(([a], [b]) => rank(a) - rank(b) || a.localeCompare(b));
	const fieldLabel = (name: string) => labels.find(([key]) => key === name)?.[1]() ?? name;
	// 回测报告列表一条一行，其余内容原样显示
	const reportLine = (r: Record<string, unknown>) =>
		[`#${r.task_id}`, r.strategies, r.periods, r.pairs, r.status, r.note]
			.filter(Boolean)
			.join(' · ');

	onMount(() => {
		void load();
		const poll = setInterval(() => void load(), 3000);
		const clock = setInterval(() => (now = Date.now()), 1000);
		return () => {
			clearInterval(poll);
			clearInterval(clock);
		};
	});

	async function load() {
		const res = await getApi('/dev/confirms');
		if (res.code !== 200) return;
		items = (res as unknown as DevListConfirmsOutput).items ?? [];
		pendingConfirms.set(countPending(items));
		loaded = true;
	}

	async function decide(id: string, approve: boolean) {
		busy = id;
		const res = await postApi('/dev/confirms/decide', { id, approve });
		failed = res.code !== 200;
		rejected = !approve && !failed;
		await load();
		busy = '';
	}

	const show = (name: string, value: unknown) =>
		typeof value === 'string'
			? value
			: name === 'reports' && Array.isArray(value)
				? value.map(reportLine).join('\n')
				: JSON.stringify(value, null, 2);

	const secondsLeft = (item: Item) => Math.max(0, Math.round((item.expires_at_ms - now) / 1000));

	function focusWanted(node: HTMLElement, id: string) {
		if (id === wanted) node.scrollIntoView({ block: 'center' });
	}
</script>

<!-- 新的待确认请求是异步出现的：礼貌地读出数量 -->
<p class="sr-only" role="status">{items.length ? `${m.cfm_title()}: ${items.length}` : ''}</p>

{#if items.length || gone || failed || rejected}
	<div class="bb-page bb-page-narrow confirms">
		<Panel title={m.cfm_title()} count={items.length} hint={m.cfm_hint()}>
			{#if rejected}<Notice tone="info" compact>{m.ux3_cfm_rejected()}</Notice>{/if}
			{#if gone && !rejected}<Notice tone="warn" compact>{m.cfm_gone()}</Notice>{/if}
			{#if failed}<Notice tone="error" compact>{m.cfm_failed()}</Notice>{/if}
			<ul class="m-0 flex list-none flex-col gap-4 p-0">
				{#each items as item (item.id)}
					<li
						id="confirm-{item.id}"
						class="rounded-md border p-3 {item.id === wanted
							? 'border-primary'
							: 'border-base-300'}"
						use:focusWanted={item.id}
					>
						<h3 class="m-0 font-medium">
							{titles[item.tool]?.() ?? item.tool}
							<code class="ml-2 text-label bb-muted">{item.tool}</code>
						</h3>
						<p class="m-0 mt-1 text-label bb-muted">{m.ux3_cfm_source()}</p>
						{#if item.client}
							<p class="m-0 mt-1 text-label break-words">
								{item.client_verified
									? m.ux5_cfm_client({ name: item.client })
									: m.ux5_cfm_client_reported({ name: item.client })}
							</p>
						{/if}
						<dl class="my-2 grid gap-x-4 gap-y-1 sm:grid-cols-[max-content_minmax(0,1fr)]">
							{#each fields(item.preview) as [name, value] (name)}
								<dt class="bb-muted">{fieldLabel(name)}</dt>
								<dd class="m-0 min-w-0">
									<pre
										class="m-0 max-h-60 overflow-auto text-label break-words whitespace-pre-wrap">{show(
											name,
											value
										)}</pre>
								</dd>
							{/each}
						</dl>
						{#if item.status === 'approved'}
							<Notice tone="ok" compact
								>{m.ux3_cfm_approved({ time: formatCountdown(secondsLeft(item)) })}</Notice
							>
						{:else}
							<div class="flex flex-wrap items-center gap-2">
								<button
									type="button"
									class="btn btn-primary btn-sm"
									disabled={!!busy || !secondsLeft(item)}
									onclick={() => decide(item.id, true)}>{m.cfm_approve()}</button
								>
								<button
									type="button"
									class="btn btn-sm"
									disabled={!!busy}
									onclick={() => decide(item.id, false)}>{m.cfm_reject()}</button
								>
								<span class="text-label bb-muted"
									>{m.ux3_cfm_expires({ time: formatCountdown(secondsLeft(item)) })}</span
								>
							</div>
						{/if}
					</li>
				{/each}
			</ul>
		</Panel>
	</div>
{:else if loaded}
	<div class="bb-page bb-page-narrow confirms">
		<p class="m-0 text-[0.8125rem] bb-muted">{m.ux3_cfm_empty()}</p>
	</div>
{/if}

<style>
	/* 下方页面自带内边距 */
	.confirms {
		padding-bottom: 0;
		min-height: 0;
	}
</style>
