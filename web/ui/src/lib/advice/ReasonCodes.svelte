<script lang="ts">
	import * as m from '$lib/paraglide/messages.js';
	import { rejectLabel } from '$lib/dash/reject-label';
	import { Disclosure } from '$lib/ui';

	const codes = [
		'advice_stale',
		'advice_direction',
		'advice_scale_zero',
		'advice_invalid',
		'advice_miss',
		'advice_cooldown'
	];
</script>

<Disclosure title={m.ux7_advice_codes_title()} variant="panel">
	<div class="bb-panel-body text-[0.8125rem]">
		<p class="mb-2 bb-muted">{m.ux7_advice_codes_hint()}</p>
		<dl class="bb-dl">
			{#each codes as code (code)}
				<dt><code class="text-xs">{code}</code></dt>
				<dd>{rejectLabel(code)}</dd>
			{/each}
		</dl>
	</div>
</Disclosure>
