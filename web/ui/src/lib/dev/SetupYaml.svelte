<script lang="ts">
	import { onMount } from 'svelte';
	import { getApi, postApi } from '../netio';
	import * as m from '../paraglide/messages.js';
	import { Tip } from '../ui';

	const files = { local: 'config.local.yml', base: 'config.yml' };
	type File = keyof typeof files;
	let file = $state<File>('local');
	let content = $state('');
	let digest = $state<string>();
	let busy = $state(true);
	let status = $state('');
	let failed = $state(false);

	onMount(() => {
		void load('local');
	});

	async function load(next: File) {
		busy = true;
		file = next;
		digest = undefined;
		content = '';
		status = '';
		failed = false;
		try {
			const response = await getApi('/dev/setup/yaml', { file });
			if (
				response.code === 200 &&
				!response.msg &&
				typeof response.data === 'string' &&
				typeof response.digest === 'string'
			) {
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
				status =
					response.code === 409
						? m.setup_conflict()
						: [m.setup_yaml_save_failed(), response.fields_errors?.reason]
								.filter(Boolean)
								.join(' ');
			}
		} finally {
			busy = false;
		}
	}
</script>

<section class="bb-panel">
	<div class="bb-panel-head">
		<h2 class="bb-panel-title">{m.dev_set_config_file()}</h2>
		<div class="join">
			{#each Object.entries(files) as [key, name], _i (_i)}
				<button
					type="button"
					class="btn btn-sm join-item font-mono text-xs"
					class:btn-active={file === key}
					aria-pressed={file === key}
					disabled={busy}
					onclick={() => load(key as File)}>{name}</button
				>
			{/each}
		</div>
	</div>
	<div class="bb-panel-body flex flex-col gap-2">
		<p class="flex items-center gap-1 text-[0.8125rem] bb-muted" id="setup-yaml-help">
			{file === 'local' ? m.local_config_desc() : m.global_config_desc()}
			<Tip text={m.setup_yaml_help()} />
		</p>
		{#if digest !== undefined}
			<label class="sr-only" for="setup-yaml">{m.setup_yaml()}</label>
			<textarea
				id="setup-yaml"
				class="textarea h-[calc(100dvh-22rem)] min-h-[20rem] w-full resize-y font-mono text-xs leading-relaxed"
				bind:value={content}
				aria-describedby="setup-yaml-help"
				spellcheck={false}
				autocomplete="off"
				autocapitalize="off"
				disabled={busy}
			></textarea>
		{:else if busy}
			<div class="skeleton h-64 w-full" role="status" aria-label={m.loading()}></div>
		{/if}
	</div>
	<div class="flex flex-wrap items-center gap-2 border-t border-base-300 px-4 py-2.5">
		<p
			class="mr-auto min-w-0 text-[0.8125rem]"
			class:text-error={failed}
			class:bb-muted={!failed}
			role="status"
		>
			{#if busy}
				<span class="inline-flex items-center gap-2"
					><span class="loading loading-spinner loading-xs" aria-hidden="true"
					></span>{m.loading()}</span
				>
			{:else}
				{status}
			{/if}
		</p>
		<button class="btn btn-sm btn-ghost" type="button" disabled={busy} onclick={() => load(file)}
			>{m.setup_reload()}</button
		>
		<button
			class="btn btn-sm btn-primary"
			type="button"
			disabled={busy || digest === undefined}
			onclick={save}>{m.save()}</button
		>
	</div>
</section>
