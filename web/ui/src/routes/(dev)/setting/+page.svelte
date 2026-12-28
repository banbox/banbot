<script lang="ts">
	import { tabKeys } from '$lib/ui/a11y';
	import { onMount } from 'svelte';
	import { getApi, postApi } from '$lib/netio';
	import * as m from '../../../lib/paraglide/messages.js';
	import { alerts } from '$lib/stores/alerts';
	import Icon from '$lib/Icon.svelte';
	import SetupForm from '../../../lib/dev/SetupForm.svelte';
	import SetupYaml from '../../../lib/dev/SetupYaml.svelte';
	import { site } from '$lib/stores/site';
	import { page } from '$app/state';
	import { modals } from '$lib/stores/modals';
	import { localizeHref, locales, getLocale } from '$lib/paraglide/runtime.js';
	import { goto } from '$app/navigation';
	import TimezoneSelect from '$lib/TimezoneSelect.svelte';
	import { themeMode, setThemeMode, type ThemeMode } from '$lib/stores/theme';
	import { PageHeader, Panel, EmptyState } from '$lib/ui';

	const themeOptions: { key: ThemeMode; text: () => string }[] = [
		{ key: 'light', text: () => m.theme_light() },
		{ key: 'dark', text: () => m.theme_dark() },
		{ key: 'system', text: () => m.theme_system() }
	];

	let configView = $state<'form' | 'yaml'>('form');

	// 构建相关状态
	let activePage = $state('config');
	let buildEnvs: string[] = $state([]);
	let buildEnvsLoaded = $state(false);
	let osMap = $state(new Map<string, string[]>());
	let selectedOS = $state('');
	let selectedArch = $state('');
	let isBuilding = $state(false);
	let buildOk = $state(false);
	let selectedLang = $state<string>(getLocale());

	// 时区相关状态

	onMount(() => {
		const tab = page.url.searchParams.get('tab');
		if (tab) {
			activePage = tab;
		}
	});

	$effect(() => {
		if (activePage === 'build') void loadBuildEnvs();
	});

	async function loadBuildEnvs() {
		const rsp = await getApi('/dev/build_envs');
		buildEnvsLoaded = true;
		if (rsp.code != 200) {
			alerts.error(rsp.msg || 'load build envs failed');
			return;
		}
		buildEnvs = rsp.items ?? [];

		// 处理环境列表
		// eslint-disable-next-line svelte/prefer-svelte-reactivity -- local scratch value inside a pure computation, not reactive state
		const tempMap = new Map<string, Set<string>>();
		buildEnvs.forEach((env) => {
			const [os, arch] = env.split('/');
			if (!tempMap.has(os)) {
				tempMap.set(os, new Set());
			}
			tempMap.get(os)?.add(arch);
		});

		// 转换为最终的 Map
		// eslint-disable-next-line svelte/prefer-svelte-reactivity -- the map is rebuilt and assigned whole, never mutated in place
		osMap = new Map();
		tempMap.forEach((archSet, os) => {
			const archArray = Array.from(archSet);
			// 固定 amd64 和 arm64 在前面
			const sortedArch = [
				...archArray.filter((arch) => arch === 'amd64'),
				...archArray.filter((arch) => arch === 'arm64'),
				...archArray.filter((arch) => arch !== 'amd64' && arch !== 'arm64')
			];
			osMap.set(os, sortedArch);
		});
	}

	let osList = $derived.by(() => {
		const keys = Array.from(osMap.keys());
		// 固定 linux, darwin, windows 在前面
		return [
			...keys.filter((os) => os === 'linux'),
			...keys.filter((os) => os === 'darwin'),
			...keys.filter((os) => os === 'windows'),
			...keys.filter((os) => !['linux', 'darwin', 'windows'].includes(os))
		];
	});

	function getArchList(): string[] {
		if (!selectedOS) return [];
		return osMap.get(selectedOS) ?? [];
	}

	async function startBuild() {
		const path = downPath;
		if (!path) return;
		const ok = await modals.confirm(m.confirm_build());
		if (!ok) return;

		isBuilding = true;
		try {
			const rsp = await postApi('/dev/build', {
				os: selectedOS,
				arch: selectedArch,
				path
			});

			if (rsp.code != 200) {
				alerts.error(rsp.msg || 'build failed');
				return;
			}
			buildOk = true;
			alerts.success(m.build_success());
		} finally {
			isBuilding = false;
		}
	}

	let downPath = $derived.by(() => {
		if (!selectedOS || !selectedArch) return;
		let path = `$/bot_${selectedOS}_${selectedArch}`;
		if (selectedOS === 'windows') {
			path = path + '.exe';
		}
		return path;
	});

	let downloadUrl = $derived.by(() => {
		const path = downPath;
		if (!path) return;
		return `${$site.apiHost}/api/dev/download?path=${path}`;
	});

	function setActivePage(page: string) {
		activePage = page;
		if (page === 'config') configView = 'form';
	}

	// language / timezone / theme 三个旧标签合并为「界面」，旧的 ?tab= 深链仍落在这里
	const section = $derived(
		activePage === 'config' || activePage === 'build' ? activePage : 'interface'
	);
	const tabs = [
		{ key: 'config', text: () => m.global_config() },
		{ key: 'build', text: () => m.build() },
		{ key: 'interface', text: () => m.dev_set_tab_interface() }
	];

	async function switchLanguage(lang: (typeof locales)[number]) {
		if (lang === selectedLang) return;
		selectedLang = lang;
		const path = page.url.pathname || '/';
		await goto(localizeHref(path, { locale: lang }));
	}
</script>

<svelte:head><title>{m.setting()} · Banbot</title></svelte:head>

<div class="bb-page {section === 'config' ? 'bb-page-mid' : 'bb-page-narrow'}">
	<PageHeader title={m.setting()} description={m.dev_set_desc()}>
		{#snippet actions()}
			{#if section === 'config'}
				<div class="join">
					<button
						type="button"
						class="btn btn-sm join-item"
						class:btn-active={configView === 'form'}
						aria-pressed={configView === 'form'}
						onclick={() => (configView = 'form')}>{m.setup_form()}</button
					>
					<button
						type="button"
						class="btn btn-sm join-item"
						class:btn-active={configView === 'yaml'}
						aria-pressed={configView === 'yaml'}
						onclick={() => (configView = 'yaml')}>{m.setup_yaml()}</button
					>
				</div>
			{/if}
		{/snippet}
		<div role="tablist" use:tabKeys class="tabs tabs-border">
			{#each tabs as tab (tab.key)}
				<button
					type="button"
					role="tab"
					class="tab"
					class:tab-active={section === tab.key}
					aria-selected={section === tab.key}
					onclick={() => setActivePage(tab.key)}>{tab.text()}</button
				>
			{/each}
		</div>
	</PageHeader>

	{#if section === 'config'}
		{#if configView === 'form'}
			<SetupForm />
		{:else}
			<SetupYaml />
		{/if}
	{:else if section === 'build'}
		<Panel title={m.dev_set_build_target()}>
			<p class="mb-4 line-clamp-2 text-[0.8125rem] bb-muted" title={m.build_desc()}>
				{m.build_desc()}
			</p>
			{#if !buildEnvsLoaded}
				<div class="grid gap-x-4 gap-y-3 sm:grid-cols-2" role="status" aria-label={m.loading()}>
					<span class="skeleton h-8 w-full"></span><span class="skeleton h-8 w-full"></span>
				</div>
			{:else if !osList.length}
				<EmptyState icon="tool" title={m.dev_set_build_envs_empty()}>
					<button type="button" class="btn btn-sm" onclick={loadBuildEnvs}>
						<Icon name="refresh" class="size-4" />{m.refresh()}
					</button>
				</EmptyState>
			{:else}
				<div class="grid gap-x-4 gap-y-3 sm:grid-cols-2">
					<label class="flex flex-col gap-1 text-sm">
						<span class="bb-muted">{m.select_os()}</span>
						<select
							class="select select-sm w-full"
							name="os"
							value={selectedOS}
							disabled={isBuilding}
							onchange={(event) => {
								selectedOS = event.currentTarget.value;
								selectedArch = '';
								buildOk = false;
							}}
						>
							<option value="">{m.deploy_choose()}</option>
							{#each osList as os (os)}<option value={os}>{os}</option>{/each}
						</select>
					</label>
					<label class="flex flex-col gap-1 text-sm">
						<span class="bb-muted">{m.select_arch()}</span>
						<select
							class="select select-sm w-full"
							name="arch"
							value={selectedArch}
							disabled={!selectedOS || isBuilding}
							onchange={(event) => {
								selectedArch = event.currentTarget.value;
								buildOk = false;
							}}
						>
							<option value="">{m.deploy_choose()}</option>
							{#each getArchList() as arch (arch)}<option value={arch}>{arch}</option>{/each}
						</select>
					</label>
				</div>
				<div class="mt-4 flex flex-wrap items-center gap-2 border-t border-base-300 pt-3">
					<p class="mr-auto min-w-0 text-[0.8125rem] bb-muted">
						{#if downPath}
							{m.dev_set_build_output()}:
							<code class="text-xs break-all">{downPath.replace('$/', '')}</code>
						{:else}
							{m.dev_set_build_pick()}
						{/if}
					</p>
					{#if buildOk && downPath}
						<a href={downloadUrl} class="btn btn-sm" target="_blank" data-no-translate>
							<Icon name="download" class="size-4" />{m.download()}
						</a>
					{/if}
					<button
						type="button"
						class="btn btn-sm btn-primary"
						disabled={!downPath || isBuilding}
						aria-busy={isBuilding}
						onclick={startBuild}
					>
						{#if isBuilding}<span class="loading loading-spinner loading-xs" aria-hidden="true"
							></span>{/if}
						{isBuilding ? m.compiling() : m.compile()}
					</button>
				</div>
			{/if}
		</Panel>
		{#if buildOk}
			<p class="flex flex-wrap items-center gap-x-4 gap-y-1 text-[0.8125rem]">
				<span class="bb-muted">{m.dev_next_step()}</span>
				<a class="link link-primary" href={localizeHref('/trade')}>{m.deploy_title()}</a>
				<a class="link link-primary" href={localizeHref('/tasks')}>{m.task_center()}</a>
			</p>
		{/if}
	{:else}
		<Panel title={m.dev_set_tab_interface()}>
			<div class="grid gap-x-4 gap-y-3 sm:grid-cols-2 lg:grid-cols-3">
				<label class="flex flex-col gap-1 text-sm">
					<span class="bb-muted">{m.language()}</span>
					<select
						class="select select-sm w-full"
						name="lang"
						value={selectedLang}
						onchange={(event) =>
							switchLanguage(event.currentTarget.value as (typeof locales)[number])}
					>
						{#each locales as lang (lang)}<option value={lang}>{lang}</option>{/each}
					</select>
				</label>
				<div class="flex flex-col gap-1 text-sm">
					<span class="bb-muted">{m.timezone()}</span>
					<TimezoneSelect
						class="select-sm w-full"
						onChange={() => alerts.success(m.save_success())}
					/>
				</div>
				<label class="flex flex-col gap-1 text-sm">
					<span class="bb-muted">{m.theme()}</span>
					<select
						class="select select-sm w-full"
						name="theme"
						value={$themeMode}
						onchange={(event) => setThemeMode(event.currentTarget.value as ThemeMode)}
					>
						{#each themeOptions as option (option.key)}<option value={option.key}
								>{option.text()}</option
							>{/each}
					</select>
				</label>
			</div>
		</Panel>
	{/if}
</div>
