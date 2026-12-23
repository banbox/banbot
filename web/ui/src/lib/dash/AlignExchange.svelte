<script lang="ts">
	import * as m from '$lib/paraglide/messages';
	import { fmtTime } from '$lib/dateutil';
	import { displayTimezone } from '$lib/stores/timezone';
	import { getAccApi, postAccApi } from '$lib/netio';
	import type { LiveGetExchangeAlignmentOutput } from '$lib/api.gen';
	import { acc } from './store';
	import { dashboardUser } from './request-account';

	// Orders filled outside the robot (a manual close): preview what booking them changes, then confirm.
	let { onchange }: { onchange: () => void } = $props();

	let preview = $state<LiveGetExchangeAlignmentOutput | null>(null);
	let password = $state('');
	let busy = $state(false);
	let error = $state('');
	const user = $derived(dashboardUser($acc.token));
	const blockers = $derived(preview?.blockers ?? []);

	function fail(r: { code: number; msg?: string }) {
		if (r.code === 401) error = m.ais_err_password();
		else if (r.code === 403) error = m.ais_err_forbidden();
		else if (r.code === 429) error = m.ais_err_busy();
		else error = m.align_failed({ reason: r.msg ?? '' });
	}

	async function read() {
		if (busy) return;
		busy = true;
		error = '';
		const r = await getAccApi('/risk_freeze/align');
		busy = false;
		if (r.code === 200) preview = r as unknown as LiveGetExchangeAlignmentOutput;
		else fail(r);
	}

	async function apply() {
		if (busy || !password || !preview) return;
		busy = true;
		error = '';
		const secret = password;
		password = '';
		const r = await postAccApi('/risk_freeze/align', {
			password: secret,
			digest: preview.digest
		});
		busy = false;
		if (r.code !== 200) {
			fail(r);
		} else {
			const out = r as unknown as LiveGetExchangeAlignmentOutput;
			// not applied: the facts changed since the preview, so show the new ones
			preview = out.applied ? null : out;
		}
		onchange();
	}

	function close() {
		preview = null;
		password = '';
		error = '';
	}
</script>

{#if !preview}
	<div class="flex flex-col gap-1">
		<p class="bb-muted">{m.align_hint()}</p>
		<div>
			<button type="button" class="btn btn-sm" disabled={busy} onclick={read}>
				{#if busy}<span class="loading loading-spinner loading-xs" aria-hidden="true"
					></span>{/if}{m.align_preview()}
			</button>
		</div>
	</div>
{:else}
	<div class="flex flex-col gap-2 border-t border-base-300 pt-2">
		<h3 class="font-semibold">{m.align_title()}</h3>
		{#if preview.orders?.length}
			<div class="overflow-x-auto">
				<table class="table table-xs">
					<caption class="bb-muted text-left">{m.align_orders()}</caption>
					<thead>
						<tr>
							<th>{m.time()}</th>
							<th>{m.symbol()}</th>
							<th>{m.side()}</th>
							<th>{m.amount()}</th>
							<th>{m.price()}</th>
							<th>{m.fee()}</th>
							<th>ID</th>
						</tr>
					</thead>
					<tbody>
						{#each preview.orders as order (order.symbol + order.exchange_id)}
							<tr>
								<td class="whitespace-nowrap">{fmtTime(order.at_ms, $displayTimezone)}</td>
								<td>{order.symbol}</td>
								<td>{order.side}</td>
								<td>{order.quantity}</td>
								<td>{order.price}</td>
								<td>{order.fee}</td>
								<td class="break-all">{order.exchange_id}</td>
							</tr>
						{/each}
					</tbody>
				</table>
			</div>
		{/if}
		{#if preview.lots?.length}
			<div class="overflow-x-auto">
				<table class="table table-xs">
					<caption class="bb-muted text-left">{m.align_lots()}</caption>
					<thead>
						<tr>
							<th>{m.symbol()}</th>
							<th>{m.strategy()}</th>
							<th>{m.align_before()}</th>
							<th>{m.align_after()}</th>
							<th>{m.price()}</th>
							<th>{m.fee()}</th>
							<th>{m.align_pnl()}</th>
						</tr>
					</thead>
					<tbody>
						{#each preview.lots as lot (lot.lot)}
							<tr>
								<td>{lot.symbol}</td>
								<td>{lot.strategy}</td>
								<td>{lot.before}</td>
								<td>{lot.after}</td>
								<td>{lot.price}</td>
								<td>{lot.fee}</td>
								<td>{lot.realized_pnl}</td>
							</tr>
						{/each}
					</tbody>
				</table>
			</div>
		{/if}
		<p>
			{m.align_cash({
				ledger: preview.ledger_cash,
				venue: preview.venue_cash,
				currency: preview.currency
			})}
		</p>
		{#if preview.cancel_orders?.length}
			<p>{m.align_cancels({ count: preview.cancel_orders.length })}</p>
		{/if}
		{#if blockers.length}
			<ul class="list-disc pl-4 text-error">
				{#each blockers as blocker (blocker)}
					<li class="break-all">{blocker}</li>
				{/each}
			</ul>
		{/if}
		<form
			class="flex flex-col gap-2"
			onsubmit={(e) => {
				e.preventDefault();
				void apply();
			}}
		>
			{#if !blockers.length}
				<label class="flex max-w-sm flex-col gap-1" for="align-pw">
					<span class="bb-muted">{m.approvals_password({ user })}</span>
					<input
						id="align-pw"
						type="password"
						autocomplete="current-password"
						class="input input-sm w-full"
						bind:value={password}
						disabled={busy}
					/>
				</label>
			{/if}
			<div class="flex flex-wrap gap-2">
				{#if !blockers.length}
					<button type="submit" class="btn btn-sm btn-error" disabled={!password || busy}>
						{#if busy}<span class="loading loading-spinner loading-xs" aria-hidden="true"
							></span>{/if}{m.align_apply()}
					</button>
				{/if}
				<button type="button" class="btn btn-sm" disabled={busy} onclick={read}
					>{m.align_preview()}</button
				>
				<button type="button" class="btn btn-sm btn-ghost" disabled={busy} onclick={close}
					>{m.cancel()}</button
				>
			</div>
		</form>
	</div>
{/if}
{#if error}<p class="text-error break-all">{error}</p>{/if}
