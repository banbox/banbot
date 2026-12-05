<script lang="ts">
  import { browser } from '$app/env';
  import { goto } from '$app/navigation';
  import { page } from '$app/state';
  import Icon from '$lib/Icon.svelte';
  import { factorDraft, researchEnabled, startResearch, validateFactor, type Validation } from '$lib/factor/api';
  import ResearchResults from '$lib/factor/ResearchResults.svelte';
  import { changedFields, fieldKeys, sampleConfig, type Draft, type Fields } from '$lib/factor/workbench';
  import * as m from '$lib/paraglide/messages.js';
  import { localizeHref } from '$lib/paraglide/runtime';
  import { onMount } from 'svelte';

  let config = $state('');
  let inspected = $state<{ config: string; draft: Draft }>();
  let index = $state<number>();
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

  onMount(() => { void checkAvailability(); });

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
    selectPolicy(result.policies?.find((entry) => entry.index === index)?.index ?? result.policies?.[0]?.index);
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

<div class="mx-auto w-full max-w-6xl min-w-0 space-y-6 px-4 py-6 sm:px-6">
  <h1 class="text-2xl font-semibold">{m.u5_factor_title()}</h1>

  {#if runId}
    {#key runId}
      <ResearchResults id={runId}/>
    {/key}
  {/if}

  <section class="space-y-4" aria-labelledby="factor-config-heading">
    <div class="flex flex-wrap items-center justify-between gap-2">
      <h2 id="factor-config-heading" class="text-lg font-semibold">{m.u5_factor_config()}</h2>
      <div class="flex flex-wrap gap-2">
        <button class="btn btn-sm" disabled={busy || dirty} onclick={() => replaceConfig(sampleConfig)}>
          {m.u5_factor_sample()}
        </button>
        <label class="btn btn-sm focus-within:outline-2" class:btn-disabled={busy || dirty}>
          <Icon name="arrow-up" class="size-4"/>
          {m.u5_factor_import()}
          <input type="file" accept=".yaml,.yml,text/yaml,application/yaml" class="sr-only"
            disabled={busy || dirty} onchange={importYaml}/>
        </label>
        <button class="btn btn-sm" disabled={busy || dirty || !config.trim()} onclick={downloadYaml}>
          <Icon name="arrow-down" class="size-4"/>
          {m.u5_factor_download()}
        </button>
      </div>
    </div>

    <p class="text-sm text-base-content/70">{m.u5_factor_archive_hint()}</p>
    <textarea class="textarea field-sizing-fixed h-64 w-full min-w-0 font-mono text-sm" wrap="off"
      spellcheck="false" aria-labelledby="factor-config-heading" readonly={busy || dirty}
      value={config} oninput={(event) => replaceConfig(event.currentTarget.value)}></textarea>

    <div class="flex flex-wrap gap-2">
      <button class="btn btn-sm" disabled={busy || dirty || !config.trim()} onclick={readPolicies}>
        {m.u5_factor_read()}
      </button>
      <button class="btn btn-sm btn-primary" disabled={busy || dirty || !enabled || !config.trim()} onclick={run}>
        {m.u5_factor_run()}
      </button>
    </div>
    {#if availabilityError}
      <p role="alert" class="break-words text-sm text-error">{availabilityError}</p>
      <button class="btn btn-sm" onclick={checkAvailability}>{m.u5_factor_retry()}</button>
    {:else if enabled === undefined}
      <p role="status" class="text-sm">{m.u5_factor_loading()}</p>
    {:else if !enabled}
      <p class="break-words text-sm text-base-content/70">{m.u5_factor_disabled()}</p>
    {/if}
  </section>

  {#if busy}
    <p role="status">{m.u5_factor_loading()}</p>
  {/if}
  {#if error}
    <p role="alert" class="whitespace-pre-wrap break-words text-error">{error}</p>
  {/if}

  {#if draft}
    <section class="space-y-4 border-t border-base-300 pt-4" aria-labelledby="factor-policy-heading">
      <h2 id="factor-policy-heading" class="text-lg font-semibold">{m.u5_factor_policy()}</h2>
      {#if policy}
        <label class="flex flex-wrap items-center gap-2 text-sm">
          {m.u5_factor_select_policy()}
          <select class="select select-sm w-auto max-w-full" value={policy.index} disabled={busy || dirty}
            onchange={(event) => selectPolicy(Number(event.currentTarget.value))}>
            {#each draft.policies as entry (entry.index)}
              <option value={entry.index}>{entry.index + 1}. {entry.name}</option>
            {/each}
          </select>
        </label>
        <div class="grid min-w-0 gap-3 sm:grid-cols-2 lg:grid-cols-3">
          {#each fieldKeys as key (key)}
            <label class="grid min-w-0 gap-1 text-sm" class:sm:col-span-2={key === 'expressions'}
              class:lg:col-span-3={key === 'expressions'}>
              <code>{key}</code>
              {#if key === 'expressions'}
                <textarea class="textarea field-sizing-fixed h-48 w-full min-w-0 font-mono" wrap="off"
                  spellcheck="false" disabled={busy} bind:value={fields[key]}
                  oninput={() => validation = undefined}></textarea>
              {:else}
                <input class="input input-sm w-full min-w-0 font-mono" disabled={busy} bind:value={fields[key]}/>
              {/if}
            </label>
          {/each}
        </div>
        <div class="flex flex-wrap gap-2">
          <button class="btn btn-sm" disabled={busy || !fields.expressions?.trim()} onclick={validate}>
            {m.u5_factor_validate()}
          </button>
          <button class="btn btn-sm" disabled={busy || !dirty} onclick={applyChanges}>
            {m.u5_factor_apply()}
          </button>
          {#if dirty}
            <button class="btn btn-sm btn-ghost" disabled={busy} onclick={() => selectPolicy(index)}>
              {m.u5_factor_discard()}
            </button>
          {/if}
        </div>
        {#if dirty}
          <p class="text-sm text-base-content/70">{m.u5_factor_pending()}</p>
        {/if}
        {#if validation}
          <div role="status" class="space-y-2">
            <h3 class="font-medium">{m.u5_factor_validated()}</h3>
            <dl class="grid min-w-0 gap-x-4 gap-y-2 text-sm sm:grid-cols-2 lg:grid-cols-3">
              {#each Object.entries(validation) as [key, value] (key)}
                <div class="min-w-0 border-t border-base-300 py-2">
                  <dt class="font-mono font-medium">{key}</dt>
                  <dd class="break-all font-mono">{typeof value === 'string' ? value : JSON.stringify(value)}</dd>
                </div>
              {/each}
            </dl>
          </div>
        {/if}
      {:else}
        <p role="status">{m.u5_factor_empty_policy()}</p>
      {/if}
    </section>
  {/if}
</div>
