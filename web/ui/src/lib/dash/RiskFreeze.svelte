<script lang="ts">
	import * as m from '$lib/paraglide/messages';
	import { fmtTime } from '$lib/dateutil';
	import { displayTimezone } from '$lib/stores/timezone';
	import { postAccApi } from '$lib/netio';
	import type { LiveGetRiskFreezeOutput } from '$lib/api.gen';
	import { acc } from './store';
	import { dashboardUser } from './request-account';
	import AlignExchange from './AlignExchange.svelte';

	// The account's risk freeze: why entries stopped, and the administrator's way to lift it.
	let { freeze, onchange }: { freeze: LiveGetRiskFreezeOutput; onchange: () => void } = $props();

	let open = $state(false);
	let password = $state('');
	let busy = $state(false);
	let error = $state('');
	const user = $derived(dashboardUser($acc.token));

	async function unfreeze() {
		if (busy || !password) return;
		busy = true;
		error = '';
		const secret = password;
		password = '';
		const r = await postAccApi('/risk_freeze', { password: secret });
		busy = false;
		if (r.code === 200) {
			open = false;
		} else if (r.code === 401) {
			error = m.ais_err_password();
		} else if (r.code === 403) {
			error = m.ais_err_forbidden();
		} else if (r.code === 429) {
			error = m.ais_err_busy();
		} else {
			error = m.risk_unfreeze_failed({ reason: r.msg ?? '' });
		}
		onchange();
	}
</script>

{#if freeze.frozen}
	<section class="bb-panel border-error" role="alert" aria-labelledby="risk-freeze-h">
		<div class="flex flex-col gap-2 p-3 text-sm">
			<h2 id="risk-freeze-h" class="font-semibold text-error">{m.risk_frozen_title()}</h2>
			{#if freeze.in_progress}
				<p class="flex items-center gap-2 font-semibold">
					<span class="loading loading-spinner loading-xs" aria-hidden="true"></span>
					{freeze.in_progress === 'align'
						? m.risk_align_in_progress()
						: m.risk_unfreeze_in_progress()}
				</p>
			{:else}
				<p class="bb-muted">{m.risk_frozen_hint()}</p>
				<dl class="grid grid-cols-[auto_1fr] gap-x-3 gap-y-1">
					<dt class="bb-muted">{m.risk_frozen_since()}</dt>
					<dd>{freeze.since_ms ? fmtTime(freeze.since_ms, $displayTimezone) : m.live_unknown()}</dd>
					<dt class="bb-muted">{m.risk_frozen_source()}</dt>
					<dd class="break-all">{freeze.source || m.live_unknown()}</dd>
					<dt class="bb-muted">{m.risk_frozen_reason()}</dt>
					<dd class="break-all">{freeze.reason || m.risk_frozen_unknown()}</dd>
				</dl>
			{/if}
			{#if freeze.in_progress}
				<!-- the running repair owns the account until it ends -->
			{:else if !freeze.can_unfreeze}
				<p class="font-semibold">{m.risk_unfreeze_admin()}</p>
			{:else if !open}
				<div>
					<button type="button" class="btn btn-sm btn-error" onclick={() => (open = true)}
						>{m.risk_unfreeze()}</button
					>
				</div>
			{:else}
				<form
					class="flex flex-col gap-2"
					onsubmit={(e) => {
						e.preventDefault();
						void unfreeze();
					}}
				>
					<label class="flex max-w-sm flex-col gap-1" for="risk-unfreeze-pw">
						<span class="bb-muted">{m.approvals_password({ user })}</span>
						<input
							id="risk-unfreeze-pw"
							type="password"
							autocomplete="current-password"
							class="input input-sm w-full"
							bind:value={password}
							disabled={busy}
						/>
					</label>
					<div class="flex flex-wrap gap-2">
						<button type="submit" class="btn btn-sm btn-error" disabled={!password || busy}>
							{#if busy}<span class="loading loading-spinner loading-xs" aria-hidden="true"
								></span>{/if}{m.risk_unfreeze()}
						</button>
						<button
							type="button"
							class="btn btn-sm btn-ghost"
							disabled={busy}
							onclick={() => {
								open = false;
								password = '';
								error = '';
							}}>{m.cancel()}</button
						>
					</div>
				</form>
			{/if}
			{#if error}<p class="text-error break-all">{error}</p>{/if}
			{#if freeze.can_unfreeze}<AlignExchange {onchange} />{/if}
		</div>
	</section>
{/if}
