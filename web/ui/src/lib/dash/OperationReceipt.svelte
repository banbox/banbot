<script lang="ts">
	import * as m from '$lib/paraglide/messages';
	import type { OperationReceipt } from './operation-receipt';

	let {
		receipt,
		action,
		success,
		target
	}: {
		receipt?: OperationReceipt;
		action: string;
		success?: string;
		target?: string;
	} = $props();
</script>

<div class="text-[0.8125rem] wrap-anywhere" role="status">
	{#if receipt}
		{@const { status, counts, replayed, reason } = receipt}
		<p class="flex flex-wrap items-center gap-x-2 gap-y-1">
			<span
				class="badge badge-soft badge-sm whitespace-nowrap"
				class:badge-success={status === 'success'}
				class:badge-warning={status === 'warning'}
				class:badge-error={status === 'error' || status === 'forbidden'}>{action}</span
			>
			{#if target}<span class="font-medium">{target}</span>{/if}
			<span
				class:text-success={status === 'success'}
				class:text-warning={status === 'warning'}
				class:text-error={status === 'error' || status === 'forbidden'}
			>
				{status === 'forbidden'
					? m.u6_receipt_forbidden()
					: status === 'error'
						? m.live_operation_failed()
						: status === 'warning'
							? m.u6_receipt_partial()
							: counts
								? m.wp16_close_submitted(counts)
								: (success ?? m.lifecycle_ok())}
			</span>
			{#if reason}<span class="bb-muted">{reason}</span>{/if}
			{#if counts && status !== 'success'}<span>{m.wp16_close_submitted(counts)}</span>{/if}
			{#if counts?.filled}<span>{m.filled_orders({ num: counts.filled })}</span>{/if}
			{#if replayed}<span class="bb-muted">{m.u6_receipt_replayed()}</span>{/if}
		</p>
	{/if}
</div>
