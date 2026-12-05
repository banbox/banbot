<script lang="ts">
  import * as m from '$lib/paraglide/messages';
  import type { OperationReceipt } from './operation-receipt';

  let { receipt, action, success, target }: {
    receipt?: OperationReceipt;
    action: string;
    success?: string;
    target?: string;
  } = $props();
</script>

<div class="text-sm break-words" role="status">
  {#if receipt}
    {@const { status, counts, replayed } = receipt}
    <p class:text-success={status === 'success'} class:text-warning={status === 'warning'}
      class:text-error={status === 'error' || status === 'forbidden'}>
      <span class="font-medium">{action}</span>{#if target} · {target}{/if}
      <span> · {status === 'forbidden' ? m.u6_receipt_forbidden()
        : status === 'error' ? m.live_operation_failed()
        : status === 'warning' ? m.u6_receipt_partial()
        : counts ? m.wp16_close_submitted(counts) : success}</span>
      {#if counts && status !== 'success'} {m.wp16_close_submitted(counts)}{/if}
      {#if counts?.filled} {m.filled_orders({ num: counts.filled })}{/if}
      {#if replayed} {m.u6_receipt_replayed()}{/if}
    </p>
  {/if}
</div>
