<script lang="ts">
	import * as m from '$lib/paraglide/messages.js';
	import { localizeHref } from '$lib/paraglide/runtime';
	import { EmptyState } from '$lib/ui';
</script>

<!-- The server runs setup-only: research routes do not exist yet, so say what to do instead of failing. -->
<EmptyState icon="setting" title={m.dev_setup_required()} description={m.onboarding_setup_only()}>
	<a class="btn btn-primary btn-sm" href={localizeHref('/setting')}>{m.onboarding_setup()}</a>
</EmptyState>
