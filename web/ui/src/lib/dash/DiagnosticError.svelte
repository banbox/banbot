<script lang="ts">
  import * as m from '$lib/paraglide/messages';
  let { state }: { state: 'permission' | 'offline' | 'failure' | 'disabled' } = $props();
  const messages = {
    permission: m.diag_permission, offline: m.diag_offline,
    failure: m.live_operation_failed, disabled: m.diag_disabled
  };
</script>

<p class="text-sm text-error" role="alert">{messages[state]()}</p>
