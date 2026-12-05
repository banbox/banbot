<script lang="ts">
	import { onMount } from 'svelte';
	import { getApi, postApi } from '../netio';
	import * as m from '../paraglide/messages.js';

	const files = { local: 'config.local.yml', base: 'config.yml' };
	type File = keyof typeof files;
	let file = $state<File>('local');
	let content = $state('');
	let digest = $state<string>();
	let busy = $state(true);
	let status = $state('');
	let failed = $state(false);

	onMount(() => { void load('local'); });

	async function load(next: File) {
		busy = true;
		file = next;
		digest = undefined;
		content = '';
		status = '';
		failed = false;
		try {
			const response = await getApi('/dev/setup/yaml', { file });
			if (response.code === 200 && !response.msg && typeof response.data === 'string' &&
				typeof response.digest === 'string') {
				content = response.data;
				digest = response.digest;
			} else {
				failed = true;
				status = m.setup_yaml_load_failed();
			}
		} finally {
			busy = false;
		}
	}

	async function save() {
		if (busy || digest === undefined) return;
		busy = true;
		status = '';
		failed = false;
		try {
			const response = await postApi('/dev/setup/yaml', { file, content, digest });
			if (response.code === 200 && !response.msg && typeof response.digest === 'string') {
				digest = response.digest;
				status = m.save_success();
			} else {
				failed = true;
				status = response.code === 409 ? m.setup_conflict() : m.setup_yaml_save_failed();
			}
		} finally {
			busy = false;
		}
	}
</script>

<div class="space-y-3">
	<div class="flex flex-wrap gap-2">
		{#each Object.entries(files) as [key, name]}
			<button type="button" class="btn btn-sm" class:btn-active={file === key} aria-pressed={file === key}
				disabled={busy} onclick={() => load(key as File)}>{name}</button>
		{/each}
	</div>
	<p class="text-sm text-base-content/70">{file === 'local' ? m.local_config_desc() : m.global_config_desc()}</p>
	<p class="text-sm text-base-content/70" id="setup-yaml-help">{m.setup_yaml_help()}</p>
	{#if digest !== undefined}
		<label class="sr-only" for="setup-yaml">{m.setup_yaml()}</label>
		<textarea id="setup-yaml" class="textarea min-h-80 w-full resize-y font-mono" bind:value={content}
			aria-describedby="setup-yaml-help" spellcheck={false} autocomplete="off" autocapitalize="off"
			disabled={busy}></textarea>
	{/if}
	<div class="flex flex-wrap gap-2">
		<button class="btn btn-primary" type="button" disabled={busy || digest === undefined} onclick={save}>{m.save()}</button>
		<button class="btn btn-ghost" type="button" disabled={busy} onclick={() => load(file)}>{m.setup_reload()}</button>
	</div>
	<p class="text-sm" class:text-error={failed} role="status">{busy ? m.loading() : status}</p>
</div>
