<script lang="ts">
	import { browser } from '$app/env';
	import { goto } from '$app/navigation';
	import { page } from '$app/state';
	import Icon from '$lib/Icon.svelte';
	import {
		factorDraft,
		researchEnabled,
		startResearch,
		validateFactor,
		type Validation
	} from '$lib/factor/api';
	import ResearchResults from '$lib/factor/ResearchResults.svelte';
	import {
		changedFields,
		fieldKeys,
		sampleConfig,
		type Draft,
		type Fields
	} from '$lib/factor/workbench';
	import * as m from '$lib/paraglide/messages.js';
	import { localizeHref } from '$lib/paraglide/runtime';
	import { getContext, onMount } from 'svelte';
	import { agentContext, type SetAgentContext } from '$lib/agent/api';
	import { pageDraft, pageSelection } from '$lib/agent/context';
	import { registerFormPrefill } from '$lib/agent/uibus';
	import { PageHeader, Panel, EmptyState, Notice, Tip } from '$lib/ui';

	let config = $state('');
	let inspected = $state<{ config: string; draft: Draft }>();
	let index = $state<number>();
	// The assistant sees the selected policy and a bounded summary of the config,
	// and may fill the config box with a draft for the user to review.
	const setAgentContext = getContext<SetAgentContext | undefined>(agentContext);
	$effect(() => {
		setAgentContext?.({
			selection: index === undefined ? undefined : pageSelection('factor_draft', index),
			draft: pageDraft('factor', config)
		});
		return () => setAgentContext?.({});
	});
	$effect(() =>
		registerFormPrefill('factor', (fields) => {
			if (
				typeof fields.config !== 'string' ||
				!fields.config.trim() ||
				Object.keys(fields).some((key) => key !== 'config')
			) {
				return { applied: false, reason: 'invalid_fields', detail: 'expected a config string' };
			}
			config = fields.config;
			return { applied: true, detail: 'config draft filled' };
		})
	);
	let fields = $state<Fields>({});
	let validation = $state<Validation>();
	let busy = $state(false);
	let error = $state('');
	let enabled = $state<boolean>();
	let availabilityError = $state('');
	const runId = $derived(browser ? page.url.searchParams.get('id') : null);
	const draft = $derived(inspected?.config === config ? inspected?.draft : undefined);
	const policy = $derived(draft?.policies?.find((entry) => entry.index === index));
	const changes = $derived(policy ? changedFields(policy.fields, fields) : {});
	const dirty = $derived(Object.keys(changes).length > 0);

	onMount(() => {
		void checkAvailability();
	});

	async function checkAvailability() {
		availabilityError = '';
		try {
			enabled = await researchEnabled();
		} catch (cause) {
			availabilityError = (cause as Error).message;
		}
	}

	function selectPolicy(value: number | undefined) {
		index = value;
		fields = { ...draft?.policies?.find((entry) => entry.index === value)?.fields };
		validation = undefined;
	}

	function showDraft(result: Draft, yaml: string) {
		config = yaml;
		inspected = { config: yaml, draft: result };
		selectPolicy(
			result.policies?.find((entry) => entry.index === index)?.index ?? result.policies?.[0]?.index
		);
	}

	function replaceConfig(yaml: string) {
		config = yaml;
		inspected = undefined;
		selectPolicy(undefined);
		error = '';
	}

	async function perform(action: () => Promise<void>) {
		if (busy) return;
		busy = true;
		error = '';
		try {
			await action();
		} catch (cause) {
			error = (cause as Error).message;
		} finally {
			busy = false;
		}
	}

	function readPolicies() {
		return perform(async () => showDraft(await factorDraft(config), config));
	}

	function applyChanges() {
		const selected = index;
		if (selected === undefined || !dirty) return;
		return perform(async () => {
			const result = await factorDraft(config, { index: selected, changes });
			if (typeof result.config !== 'string') throw new Error(m.u5_factor_missing_config());
			showDraft(result, result.config);
		});
	}

	function validate() {
		return perform(async () => {
			validation = undefined;
			validation = await validateFactor(fields.expressions ?? '');
		});
	}

	function run() {
		return perform(async () => {
			const result = await startResearch(config);
			await goto(localizeHref(`/factor/?${new URLSearchParams({ id: result.id })}#factor-results`));
		});
	}

	const fieldTips: Record<(typeof fieldKeys)[number], () => string> = {
		definition: m.u5_factor_f_definition,
		expressions: m.u5_factor_f_expressions,
		'portfolio.builder': m.u5_factor_f_portfolio_builder,
		'portfolio.mode': m.u5_factor_f_portfolio_mode,
		'portfolio.k': m.u5_factor_f_portfolio_k,
		'portfolio.long_notional': m.u5_factor_f_portfolio_long_notional,
		'portfolio.short_notional': m.u5_factor_f_portfolio_short_notional
	};

	function importYaml(event: Event & { currentTarget: HTMLInputElement }) {
		const file = event.currentTarget.files?.[0];
		event.currentTarget.value = '';
		if (file) void perform(async () => replaceConfig(await file.text()));
	}

	function downloadYaml() {
		const url = URL.createObjectURL(new Blob([config], { type: 'application/yaml' }));
		const link = document.createElement('a');
		link.href = url;
		link.download = 'factor.yml';
		link.click();
		setTimeout(() => URL.revokeObjectURL(url), 1000);
	}
</script>

<svelte:head>
	<title>{m.u5_factor_title()} - Banbot</title>
</svelte:head>

<div class="bb-page min-w-0">
	<PageHeader title={m.u5_factor_title()} description={m.dr_factor_desc()}>
		{#snippet actions()}
			<a class="btn btn-sm" href={localizeHref('/tasks')}>{m.task_center()}</a>
		{/snippet}
	</PageHeader>

	<div class="grid min-w-0 items-start gap-4 lg:grid-cols-[minmax(0,5fr)_minmax(0,6fr)]">
		<div class="flex min-w-0 flex-col gap-4">
			<section class="bb-panel" aria-labelledby="factor-config-heading">
				<div class="bb-panel-head">
					<h2 id="factor-config-heading" class="bb-panel-title">
						{m.u5_factor_config()}<Tip text={m.u5_factor_archive_hint()} class="ml-1" />
					</h2>
					<div class="bb-toolbar">
						<button
							class="btn btn-xs btn-ghost"
							disabled={busy || dirty}
							onclick={() => replaceConfig(sampleConfig)}
						>
							{m.u5_factor_sample()}
						</button>
						<label
							class="btn btn-xs btn-ghost focus-within:outline-2"
							class:btn-disabled={busy || dirty}
						>
							{m.u5_factor_import()}
							<input
								type="file"
								accept=".yaml,.yml,text/yaml,application/yaml"
								class="sr-only"
								disabled={busy || dirty}
								onchange={importYaml}
							/>
						</label>
						<button
							class="btn btn-xs btn-ghost"
							disabled={busy || dirty || !config.trim()}
							onclick={downloadYaml}
						>
							<Icon name="download" class="size-3.5" />
							{m.u5_factor_download()}
						</button>
					</div>
				</div>
				<div class="bb-panel-body flex flex-col gap-3">
					{#if enabled === false}
						<Notice tone="warn" compact>{m.u5_factor_disabled()}</Notice>
					{/if}
					<textarea
						class="textarea field-sizing-fixed h-[40dvh] min-h-72 resize-y w-full min-w-0 font-mono text-[0.8125rem]"
						wrap="off"
						spellcheck="false"
						aria-labelledby="factor-config-heading"
						readonly={busy || dirty}
						value={config}
						oninput={(event) => replaceConfig(event.currentTarget.value)}
					></textarea>

					{#if availabilityError}
						<div class="flex flex-wrap items-center gap-3">
							<p role="alert" class="min-w-0 flex-1 break-words text-xs text-error">
								{availabilityError}
							</p>
							<button class="btn btn-sm" onclick={checkAvailability}>{m.u5_factor_retry()}</button>
						</div>
					{:else if enabled === undefined}
						<p role="status" class="bb-muted flex items-center gap-2 text-xs">
							<span class="loading loading-spinner loading-xs"></span>{m.u5_factor_loading()}
						</p>
					{/if}
					{#if error}
						<p role="alert" class="whitespace-pre-wrap break-words text-xs text-error">{error}</p>
					{/if}

					<div class="flex flex-wrap items-center justify-end gap-2">
						{#if busy}
							<p role="status" class="bb-muted mr-auto flex items-center gap-2 text-xs">
								<span class="loading loading-spinner loading-xs"></span>{m.u5_factor_loading()}
							</p>
						{/if}
						<button
							class="btn btn-sm"
							disabled={busy || dirty || !config.trim()}
							onclick={readPolicies}
						>
							{m.u5_factor_read()}
						</button>
						<button
							class="btn btn-sm btn-primary"
							disabled={busy || dirty || !enabled || !config.trim()}
							onclick={run}
						>
							<Icon name="play" class="size-4" />{m.u5_factor_run()}
						</button>
					</div>
				</div>
			</section>

			{#if draft}
				<section class="bb-panel" aria-labelledby="factor-policy-heading">
					<div class="bb-panel-head">
						<h2 id="factor-policy-heading" class="bb-panel-title">{m.u5_factor_policy()}</h2>
						{#if policy}
							<select
								class="select select-sm w-auto max-w-56"
								aria-label={m.u5_factor_select_policy()}
								value={policy.index}
								disabled={busy || dirty}
								onchange={(event) => selectPolicy(Number(event.currentTarget.value))}
							>
								{#each draft.policies as entry (entry.index)}
									<option value={entry.index}>{entry.index + 1}. {entry.name}</option>
								{/each}
							</select>
						{/if}
					</div>
					{#if policy}
						<div class="bb-panel-body flex flex-col gap-3">
							<div class="grid min-w-0 gap-x-4 gap-y-3 sm:grid-cols-2">
								{#each fieldKeys as key (key)}
									<label
										class="flex min-w-0 flex-col gap-1 text-sm"
										class:sm:col-span-2={key === 'expressions'}
									>
										<code class="bb-muted text-xs" title={fieldTips[key]()}
											>{key}<Tip text={fieldTips[key]()} class="ml-1" /></code
										>
										{#if key === 'expressions'}
											<textarea
												class="textarea field-sizing-fixed h-48 min-h-32 resize-y w-full min-w-0 font-mono text-[0.8125rem]"
												wrap="off"
												spellcheck="false"
												disabled={busy}
												bind:value={fields[key]}
												oninput={() => (validation = undefined)}
											></textarea>
										{:else}
											<input
												class="input input-sm w-full min-w-0 font-mono"
												disabled={busy}
												bind:value={fields[key]}
											/>
										{/if}
									</label>
								{/each}
							</div>
							{#if dirty}
								<p class="bb-muted text-xs">{m.u5_factor_pending()}</p>
							{/if}
							<div class="flex flex-wrap justify-end gap-2">
								{#if dirty}
									<button
										class="btn btn-sm btn-ghost"
										disabled={busy}
										onclick={() => selectPolicy(index)}
									>
										{m.u5_factor_discard()}
									</button>
								{/if}
								<button
									class="btn btn-sm"
									disabled={busy || !fields.expressions?.trim()}
									onclick={validate}
								>
									{m.u5_factor_validate()}
								</button>
								<button class="btn btn-sm" disabled={busy || !dirty} onclick={applyChanges}>
									{m.u5_factor_apply()}
								</button>
							</div>
							{#if validation}
								<div role="status" class="space-y-2 border-t border-base-300 pt-3">
									<h3 class="flex items-center gap-1.5 text-sm font-semibold">
										<Icon
											name="check-circle"
											class="size-4 text-success"
										/>{m.u5_factor_validated()}
									</h3>
									<dl class="bb-dl">
										{#each Object.entries(validation) as [key, value] (key)}
											<dt class="font-mono text-xs">{key}</dt>
											<dd class="break-all font-mono text-xs">
												{typeof value === 'string' ? value : JSON.stringify(value)}
											</dd>
										{/each}
									</dl>
								</div>
							{/if}
						</div>
					{:else}
						<EmptyState title={m.u5_factor_empty_policy()} />
					{/if}
				</section>
			{/if}
		</div>

		<div class="min-w-0">
			{#if runId}
				{#key runId}
					<ResearchResults id={runId} />
				{/key}
			{:else}
				<Panel title={m.u5_factor_results()}>
					<EmptyState
						icon="flask"
						title={m.dr_factor_idle()}
						description={m.dr_factor_idle_desc()}
					/>
				</Panel>
			{/if}
		</div>
	</div>
</div>
