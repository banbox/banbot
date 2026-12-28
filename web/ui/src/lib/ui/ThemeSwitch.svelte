<script lang="ts">
	import { closeOnEscape } from './a11y';
	import Icon from '$lib/Icon.svelte';
	import * as m from '$lib/paraglide/messages.js';
	import { themeMode, setThemeMode, type ThemeMode } from '$lib/stores/theme';

	const options: { key: ThemeMode; icon: string; text: () => string }[] = [
		{ key: 'light', icon: 'sun', text: () => m.theme_light() },
		{ key: 'dark', icon: 'moon', text: () => m.theme_dark() },
		{ key: 'system', icon: 'theme', text: () => m.theme_system() }
	];
	const current = $derived(options.find((option) => option.key === $themeMode) ?? options[2]);
	let menu = $state<HTMLDetailsElement>();
</script>

<details class="dropdown dropdown-end" bind:this={menu} use:closeOnEscape>
	<summary class="btn btn-ghost btn-sm btn-square" aria-label={m.theme()} title={m.theme()}>
		<Icon name={current.icon} class="size-[1.125rem]" />
	</summary>
	<ul class="dropdown-content menu menu-sm z-30 mt-1 w-40 rounded-md bg-base-100 p-1">
		{#each options as option (option.key)}
			<li>
				<button
					type="button"
					aria-pressed={$themeMode === option.key}
					class={$themeMode === option.key ? 'font-semibold text-primary' : ''}
					onclick={() => {
						setThemeMode(option.key);
						menu?.removeAttribute('open');
						menu?.querySelector('summary')?.focus();
					}}
				>
					<Icon name={option.icon} class="size-4" />{option.text()}
				</button>
			</li>
		{/each}
	</ul>
</details>
