<script lang="ts">
	import * as m from '$lib/paraglide/messages.js';
	import Untrusted from './Untrusted.svelte';

	let {
		text,
		limit = 200,
		block = false
	}: { text: string; limit?: number; block?: boolean } = $props();
</script>

<Untrusted {text} {limit} {block} more={m.advice_more()} less={m.advice_less()} />
