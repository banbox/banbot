<script lang="ts">
	import Icon from '$lib/Icon.svelte';
	import * as m from '$lib/paraglide/messages.js';
	import { fmtTime } from '$lib/dateutil';
	import { displayTimezone } from '$lib/stores/timezone';
	import { EmptyState, Panel, Trunc } from '$lib/ui';
	import type { TokenRow } from './connect';
	import { levelLabel, statusLabel } from './text';

	let {
		rows,
		loading,
		failed,
		revoking = '',
		revokeError = false,
		onretry,
		onrevoke
	}: {
		rows: TokenRow[];
		loading: boolean;
		failed: boolean;
		/** 正在撤销的记录 id */
		revoking?: string;
		revokeError?: boolean;
		onretry: () => void;
		onrevoke: (id: string) => void;
	} = $props();

	// 撤销不可恢复：第一次点击只进入确认状态
	let confirming = $state('');
	const badge = {
		active: 'badge-success',
		expired: 'badge-ghost',
		revoked: 'badge-ghost'
	} as const;
</script>

<Panel title={m.ai_conn_title()} titleId="ai-conn" flush count={rows.length || undefined}>
	{#if loading && !rows.length}
		<div class="space-y-2 p-4" role="status" aria-label={m.loading()}>
			<div class="skeleton h-5 w-2/3"></div>
			<div class="skeleton h-5 w-1/2"></div>
		</div>
	{:else if failed}
		<EmptyState tone="error" icon="alert" title={m.ai_conn_failed()}>
			<button type="button" class="btn btn-sm" onclick={onretry}
				><Icon name="refresh" class="size-4" />{m.agent_retry()}</button
			>
		</EmptyState>
	{:else if !rows.length}
		<EmptyState
			icon="academic"
			title={m.ai_conn_empty_title()}
			description={m.ai_conn_empty_desc()}
		/>
	{:else}
		<table class="table table-sm bb-cards" aria-labelledby="ai-conn">
			<thead>
				<tr>
					<th>{m.ai_col_name()}</th>
					<th>{m.ai_col_level()}</th>
					<th class="num">{m.ai_col_last_used()}</th>
					<th class="num">{m.ai_col_expires()}</th>
					<th>{m.ai_col_status()}</th>
					<th class="text-right"><span class="sr-only">{m.actions()}</span></th>
				</tr>
			</thead>
			<tbody>
				{#each rows as row (row.id)}
					<tr class:opacity-60={row.status !== 'active'}>
						<td class="font-medium">
							{#if row.label}<Trunc text={row.label} max="16rem" />{:else}<span class="bb-muted"
									>{m.ai_unnamed_conn()} ·
									<span class="font-mono text-xs">{row.id.slice(0, 6)}</span></span
								>{/if}
						</td>
						<td class="whitespace-nowrap" data-label={m.ai_col_level()}>{levelLabel(row.level)}</td>
						<td class="num whitespace-nowrap" data-label={m.ai_col_last_used()}
							>{row.lastUsed ? fmtTime(row.lastUsed, $displayTimezone) : m.ai_never_used()}</td
						>
						<td class="num whitespace-nowrap" data-label={m.ai_col_expires()}
							>{fmtTime(row.expires, $displayTimezone)}</td
						>
						<td data-label={m.ai_col_status()}
							><span class="badge badge-soft badge-sm {badge[row.status]}"
								>{statusLabel(row.status)}</span
							></td
						>
						<td class="text-right">
							{#if row.status === 'active'}
								{#if confirming === row.id}
									<div class="inline-flex items-center gap-1.5">
										<button
											type="button"
											class="btn btn-outline btn-error btn-xs"
											disabled={revoking === row.id}
											onclick={() => {
												onrevoke(row.id);
												confirming = '';
											}}
										>
											{#if revoking === row.id}<span
													class="loading loading-spinner loading-xs"
													aria-hidden="true"
												></span>{/if}
											{m.ai_revoke_confirm()}
										</button>
										<button
											type="button"
											class="btn btn-ghost btn-xs"
											onclick={() => (confirming = '')}>{m.cancel()}</button
										>
									</div>
								{:else}
									<button
										type="button"
										class="btn btn-ghost btn-xs text-error"
										disabled={revoking === row.id}
										onclick={() => (confirming = row.id)}
									>
										{#if revoking === row.id}<span
												class="loading loading-spinner loading-xs"
												aria-hidden="true"
											></span>{/if}
										{m.ai_revoke()}
									</button>
								{/if}
							{/if}
						</td>
					</tr>
				{/each}
			</tbody>
		</table>
		{#if confirming}
			<p class="border-t border-base-300 px-4 py-2 text-[0.8125rem] text-warning" role="status">
				{m.ai_revoke_keeps()}
			</p>
		{/if}
		<div class="border-t border-base-300 px-4 py-2 text-[0.8125rem]" role="status">
			{#if revokeError}
				<span class="text-error">{m.ai_revoke_failed()}</span>
			{:else}
				<span class="bb-muted">{m.ai_revoke_hint()}</span>
			{/if}
		</div>
	{/if}
</Panel>
