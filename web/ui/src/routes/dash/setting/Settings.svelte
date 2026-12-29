<script lang="ts">
	import { tabKeys } from '$lib/ui/a11y';
	import { onMount } from 'svelte';
	import { get } from 'svelte/store';
	import * as m from '$lib/paraglide/messages';
	import { displayTimezone } from '$lib/stores/timezone';
	import { fmtTime } from '$lib/dateutil';
	import { getOps, remoteKey, runLiveAction } from '$lib/dash/ops';
	import { acc } from '$lib/dash/store';
	import ConfigEdit from './ConfigEdit.svelte';
	import NotificationSettings from './NotificationSettings.svelte';
	import { configAccountIdentity } from './config-edit';
	import OperationReceipt from '$lib/dash/OperationReceipt.svelte';
	import { operationReceipt, type OperationReceipt as Receipt } from '$lib/dash/operation-receipt';

	import TimezoneSelect from '$lib/TimezoneSelect.svelte';
	import { PageHeader, Panel } from '$lib/ui';

	const tabs = [
		{ id: 'basic', label: m.dash_settings_tab_basic },
		{ id: 'config', label: m.dash_settings_tab_config },
		{ id: 'notify', label: m.dash_settings_tab_notify }
	] as const;
	let tab = $state<(typeof tabs)[number]['id']>('basic');

	const account = configAccountIdentity(get(acc));
	let mounted = false;
	let opsAvailable = $state(false);
	let canWrite = $state(false);
	let untilMS = $state(0);
	let now = $state(Date.now());
	let paused = $derived(untilMS > now);
	let hours = $state<number | undefined>(1);
	let busy = $state(false);
	let receipt = $state<Receipt>();
	let receiptAction = $state('');
	const hoursInvalid = $derived(
		hours === undefined || hours === null || !Number.isInteger(hours) || hours < 1 || hours > 168
	);
	let pauseAttempt: { hours: number; enabled: boolean; key: string } | undefined;

	function isCurrentAccount() {
		return mounted && account === configAccountIdentity(get(acc));
	}

	async function loadData() {
		const ops = await getOps();
		if (!isCurrentAccount()) return;
		opsAvailable = ops.code === 200;
		canWrite = opsAvailable && ops.can_write === true;
		untilMS = opsAvailable ? ops.entry_until_ms : 0;
		now = Date.now();
	}

	// preview of the pause end for the hours typed in
	const pausePreview = $derived(
		hoursInvalid ? '' : fmtTime(Date.now() + (hours ?? 0) * 3_600_000, $displayTimezone)
	);

	// roving tabindex + arrow keys, as ARIA tabs require
	function tabKey(event: KeyboardEvent, index: number) {
		const last = tabs.length - 1;
		const next =
			event.key === 'ArrowRight'
				? index === last
					? 0
					: index + 1
				: event.key === 'ArrowLeft'
					? index === 0
						? last
						: index - 1
					: event.key === 'Home'
						? 0
						: event.key === 'End'
							? last
							: -1;
		if (next < 0) return;
		event.preventDefault();
		tab = tabs[next].id;
		document.getElementById(`settings-tab-${tabs[next].id}`)?.focus();
	}

	async function setEntry(enabled: boolean) {
		if (
			!isCurrentAccount() ||
			busy ||
			!canWrite ||
			(!enabled && (!hours || hours < 1 || hours > 168))
		)
			return;
		const disableHours = enabled ? 0 : hours!;
		if (pauseAttempt?.enabled !== enabled || pauseAttempt.hours !== disableHours) {
			pauseAttempt = { hours: disableHours, enabled, key: remoteKey() };
		}
		busy = true;
		receipt = undefined;
		receiptAction = enabled ? m.live_resume_entry() : m.live_pause_entry();
		try {
			const rsp = await runLiveAction(
				'set_entry_pause',
				{ enabled, disable_hours: disableHours },
				pauseAttempt.key
			);
			if (!isCurrentAccount()) return;
			receipt = operationReceipt(rsp);
			if (rsp.code !== 200) return;
			pauseAttempt = undefined;
			untilMS = rsp.entry_until_ms;
			now = Date.now();
		} finally {
			busy = false;
		}
	}

	onMount(() => {
		mounted = true;
		void loadData();
		return () => {
			mounted = false;
		};
	});

	// flip to "entries enabled" once when the pause expires, instead of ticking every second
	$effect(() => {
		if (untilMS <= now) return;
		const timer = setTimeout(() => (now = Date.now()), untilMS - now + 50);
		return () => clearTimeout(timer);
	});
</script>

<div class="bb-page bb-page-narrow">
	<PageHeader title={m.config()}>
		<div class="tabs tabs-border" role="tablist" use:tabKeys aria-label={m.config()}>
			{#each tabs as item, index (item.id)}
				<button
					type="button"
					role="tab"
					id="settings-tab-{item.id}"
					class="tab"
					class:tab-active={tab === item.id}
					aria-selected={tab === item.id}
					aria-controls="settings-panel-{item.id}"
					tabindex={tab === item.id ? 0 : -1}
					onkeydown={(event) => tabKey(event, index)}
					onclick={() => (tab = item.id)}>{item.label()}</button
				>
			{/each}
		</div>
	</PageHeader>

	<!-- 三个分区始终挂载，切换只改变可见性，未保存的草稿与预览不会丢失 -->
	<div
		id="settings-panel-basic"
		role="tabpanel"
		aria-labelledby="settings-tab-basic"
		tabindex="0"
		class:hidden={tab !== 'basic'}
	>
		<div class="flex flex-col gap-4">
			<Panel title={m.settings_browser_display()}>
				<label class="flex max-w-sm flex-col gap-1 text-[0.8125rem]">
					<span class="bb-muted">{m.timezone()}</span>
					<TimezoneSelect class="select-sm w-full" />
					<span class="text-xs bb-subtle">{m.dash_settings_timezone_hint()}</span>
				</label>
			</Panel>

			{#if opsAvailable}
				<Panel title={m.live_account_entry()}>
					{#snippet actions()}
						<span
							class="badge badge-soft badge-sm h-auto {paused ? 'badge-warning' : 'badge-success'}"
							aria-live="polite"
						>
							{paused
								? m.live_entry_paused_until({ time: fmtTime(untilMS, $displayTimezone) })
								: m.live_entry_enabled()}
						</span>
					{/snippet}
					{#if canWrite}
						<form
							class="flex flex-col gap-4"
							onsubmit={(event) => {
								event.preventDefault();
								setEntry(false);
							}}
						>
							<label class="flex max-w-xs flex-col gap-1 text-[0.8125rem]">
								<span class="bb-muted">{m.live_pause_hours()}</span>
								<input
									class="input input-sm w-full"
									type="number"
									min="1"
									max="168"
									step="1"
									required
									bind:value={hours}
									aria-invalid={hoursInvalid ? 'true' : undefined}
								/>
								{#if hoursInvalid}<span class="text-xs text-error"
										>{m.dash_settings_hours_error()}</span
									>{:else if pausePreview}<span class="text-xs bb-muted"
										>{m.settings_pause_until({ time: pausePreview })}</span
									>{/if}
							</label>
							<OperationReceipt {receipt} action={receiptAction} />
							<div class="flex flex-wrap justify-end gap-2">
								{#if paused}
									<button
										type="button"
										class="btn btn-sm btn-primary"
										disabled={busy}
										onclick={() => setEntry(true)}
									>
										{m.live_resume_entry()}
									</button>
								{/if}
								<button
									type="submit"
									class="btn btn-sm bb-tap {paused ? '' : 'btn-warning'}"
									disabled={busy || hoursInvalid}
								>
									{#if busy}<span class="loading loading-spinner loading-xs" aria-hidden="true"
										></span>{/if}
									{m.live_pause_entry()}
								</button>
							</div>
						</form>
					{:else}
						<p class="text-[0.8125rem] bb-muted">{m.dash_settings_readonly()}</p>
					{/if}
				</Panel>
			{/if}
		</div>
	</div>

	<div
		id="settings-panel-config"
		role="tabpanel"
		aria-labelledby="settings-tab-config"
		tabindex="0"
		class:hidden={tab !== 'config'}
	>
		<ConfigEdit />
	</div>

	<div
		id="settings-panel-notify"
		role="tabpanel"
		aria-labelledby="settings-tab-notify"
		tabindex="0"
		class:hidden={tab !== 'notify'}
	>
		<NotificationSettings />
	</div>
</div>
