<script lang="ts">
	import * as m from '$lib/paraglide/messages.js';
	import { modals } from '$lib/stores/modals';
	import { Panel } from '$lib/ui';
	import Text from './Text.svelte';
	import { pushPosture } from './api';
	import { untrack } from 'svelte';
	import {
		ACTIONS,
		emptyPushForm,
		htmlText,
		maxTtlMinutes,
		pushBody,
		validatePush,
		type AdviceStatus,
		type PushErrors
	} from './logic';
	import { actionLabel, pushErrorLabel } from './labels';

	let { status, pushed }: { status: AdviceStatus; pushed: () => void } = $props();
	let form = $state(emptyPushForm());
	const ttlMax = $derived(maxTtlMinutes(status.posture?.ttl_ms));
	// the offered default must be one the robot accepts
	untrack(() => (form.ttlMinutes = String(Math.min(Number(form.ttlMinutes), ttlMax))));
	let errors = $state<PushErrors>({});
	let busy = $state(false);
	let refusal = $state('');
	let done = $state('');
	const policies = $derived(status.posture?.policies ?? []);
	const instruments = $derived([
		...new Set(['*', ...(status.postures ?? []).map((p) => p.instrument)])
	]);

	async function submit(event: SubmitEvent) {
		event.preventDefault();
		if (busy) return;
		errors = validatePush(form, status.posture?.ttl_ms);
		refusal = '';
		done = '';
		if (Object.keys(errors).length) return;
		// busy from the question on: a second submit must not ask (and push) again
		busy = true;
		const body = pushBody(form);
		const confirmed = await modals.confirm(
			// one block, so the dialog's layout does not split the sentence at the values
			`<p>${m.advice_push_confirm({
				policy: htmlText(body.policy),
				instrument: htmlText(body.instrument),
				action: actionLabel(form.action),
				ratio: htmlText(form.ratio),
				minutes: htmlText(form.ttlMinutes),
				mode: htmlText(status.mode ?? '')
			})}</p>`
		);
		if (!confirmed) {
			busy = false;
			return;
		}
		const rsp = await pushPosture(body);
		busy = false;
		if (rsp.code !== 200) {
			refusal = rsp.msg || m.advice_load_failed();
			return;
		}
		done = m.advice_pushed_ok({ id: String(rsp.id ?? ''), mode: String(rsp.mode ?? '') });
		pushed();
	}
</script>

{#snippet err(key: keyof PushErrors)}
	{#if errors[key]}<span class="text-xs text-error" role="alert"
			>{pushErrorLabel(errors[key]!, ttlMax)}</span
		>{/if}
{/snippet}

<Panel title={m.advice_push_title()} hint={m.advice_push_hint()}>
	<form class="grid gap-3 text-[0.8125rem] sm:grid-cols-2" onsubmit={submit} novalidate>
		<label class="flex min-w-0 flex-col gap-1">
			<span>{m.advice_policy()}</span>
			<input
				class="input input-sm w-full"
				list="advice-policies"
				bind:value={form.policy}
				aria-invalid={!!errors.policy}
			/>
			{@render err('policy')}
		</label>
		<label class="flex min-w-0 flex-col gap-1">
			<span>{m.advice_instrument()}</span>
			<input
				class="input input-sm w-full"
				list="advice-instruments"
				bind:value={form.instrument}
				aria-invalid={!!errors.instrument}
			/>
			{@render err('instrument')}
		</label>
		<datalist id="advice-policies"
			>{#each policies as item (item)}<option value={item}></option>{/each}</datalist
		>
		<datalist id="advice-instruments"
			>{#each instruments as item (item)}<option value={item}></option>{/each}</datalist
		>
		<label class="flex min-w-0 flex-col gap-1">
			<span>{m.advice_action()}</span>
			<select class="select select-sm w-full" bind:value={form.action}>
				{#each ACTIONS as item (item)}<option value={item}>{actionLabel(item)}</option>{/each}
			</select>
		</label>
		<label class="flex min-w-0 flex-col gap-1">
			<span>{m.advice_ratio()}</span>
			<input
				class="input input-sm w-full"
				inputmode="decimal"
				bind:value={form.ratio}
				aria-invalid={!!errors.ratio}
			/>
			<span class="text-xs bb-muted">{m.ux7_advice_ratio_hint()}</span>
			{@render err('ratio')}
		</label>
		<label class="flex min-w-0 flex-col gap-1">
			<span>{m.advice_confidence()} (0–1)</span>
			<input
				class="input input-sm w-full"
				inputmode="decimal"
				bind:value={form.confidence}
				aria-invalid={!!errors.confidence}
			/>
			{@render err('confidence')}
		</label>
		<label class="flex min-w-0 flex-col gap-1">
			<span>{m.advice_ttl()}</span>
			<input
				class="input input-sm w-full"
				inputmode="numeric"
				bind:value={form.ttlMinutes}
				aria-invalid={!!errors.ttlMinutes}
			/>
			{#if status.posture?.ttl_ms}<span class="text-xs bb-muted"
					>{m.ux8_advice_ttl_hint({ max: ttlMax })}</span
				>{/if}
			{@render err('ttlMinutes')}
		</label>
		<label class="flex min-w-0 flex-col gap-1 sm:col-span-2">
			<span>{m.advice_reason()}</span>
			<input
				class="input input-sm w-full"
				maxlength="300"
				bind:value={form.reason}
				aria-invalid={!!errors.reason}
			/>
			{@render err('reason')}
		</label>
		<label class="flex min-w-0 flex-col gap-1">
			<span>{m.advice_model_opt()}</span>
			<input class="input input-sm w-full" bind:value={form.model} aria-invalid={!!errors.model} />
			{@render err('model')}
		</label>
		<label class="flex min-w-0 flex-col gap-1">
			<span>{m.advice_source_ref_opt()}</span>
			<input
				class="input input-sm w-full"
				bind:value={form.sourceRef}
				aria-invalid={!!errors.sourceRef}
			/>
			{@render err('sourceRef')}
		</label>
		<div class="flex flex-col gap-2 sm:col-span-2">
			{#if refusal}<p role="alert" class="text-error">
					{m.advice_push_refused()}
					<Text text={refusal} />
				</p>{/if}
			{#if done}<p role="status" class="text-success">{done}</p>{/if}
			<div>
				<button type="submit" class="btn btn-sm btn-primary" disabled={busy}
					>{m.advice_push_submit()}</button
				>
			</div>
		</div>
	</form>
</Panel>
