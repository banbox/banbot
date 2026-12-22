<script lang="ts">
	import { page } from '$app/state';
	import type { Snippet } from 'svelte';

	let { children }: { children: Snippet } = $props();
</script>

<!-- the detail page reads ?id= once on mount: following a link to another record remounts it -->
{#key page.url.searchParams.get('id')}
	{@render children()}
{/key}
