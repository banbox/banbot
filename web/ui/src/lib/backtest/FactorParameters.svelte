<script lang="ts">
  import { SvelteSet } from 'svelte/reactivity';
  import * as m from '$lib/paraglide/messages.js';
  import { factorChanges, type FactorDefinition, type FactorEdit, type FactorPolicy } from './factorParams';

  let { definitions, policies, loading, saving, error, edit }: {
    definitions: FactorDefinition[];
    policies: FactorPolicy[] | null;
    loading: boolean;
    saving: boolean;
    error: string;
    edit: (change: FactorEdit) => Promise<boolean>;
  } = $props();

  const id = $props.id();
  let selected = $state('');
  let invalidPolicy = $state<number | null>(null);
  const touched = new WeakMap<HTMLFormElement, Set<string>>();

  function markEdited(event: Event & { currentTarget: HTMLFormElement }) {
    if (!(event.target instanceof HTMLInputElement || event.target instanceof HTMLSelectElement)) return;
    const fields = touched.get(event.currentTarget) ?? new SvelteSet<string>();
    fields.add(event.target.name);
    touched.set(event.currentTarget, fields);
    invalidPolicy = null;
  }

  async function apply(event: SubmitEvent & { currentTarget: HTMLFormElement }, policy: FactorPolicy) {
    event.preventDefault();
    if (saving) return;
    const form = event.currentTarget;
    const changes = factorChanges(policy, new FormData(form), touched.get(form));
    invalidPolicy = changes === null ? policy.index : null;
    if (changes && Object.keys(changes).length && await edit({ index: policy.index, changes })) {
      touched.delete(form);
    }
  }

  async function add(event: SubmitEvent) {
    event.preventDefault();
    if (selected && !saving && await edit({ definition: selected })) selected = '';
  }
</script>

<div>
  {#if definitions.length}
    <div class="flex justify-end border-t border-base-300 px-4 py-2">
      <form class="flex min-w-0 max-w-full items-center gap-2" onsubmit={add}>
        <select class="select select-sm min-w-0" aria-label={m.factor_params_strategy()} bind:value={selected} disabled={!policies || saving}>
          <option value="" disabled>{m.factor_params_strategy()}</option>
          {#each definitions as definition (definition.id)}
            <option value={definition.name}>{definition.name}</option>
          {/each}
        </select>
        <button class="btn btn-outline btn-sm shrink-0" disabled={!selected || !policies || saving}>
          {m.factor_params_add()}
        </button>
      </form>
    </div>
  {/if}

  {#if loading || saving}
    <p class="flex items-center gap-2 px-4 py-2 text-sm text-base-content/80" role="status">
      <span class="loading loading-spinner loading-xs" aria-hidden="true"></span>
      {saving ? m.factor_params_applying() : m.factor_params_loading()}
    </p>
  {/if}
  {#if error}
    <p class="wrap-anywhere px-4 py-2 text-sm text-error" role="alert">{error}</p>
  {/if}
  {#if policies?.length === 0}
    <p class="px-4 py-3 text-sm text-base-content/80">{m.factor_params_empty()}</p>
  {/if}

  {#each policies ?? [] as policy (policy.index)}
    {@const definition = policy.definition}
    <article class="border-t border-base-300 px-4 py-3">
      <div class="flex flex-wrap items-baseline gap-x-3 gap-y-1">
        <h4 class="wrap-anywhere font-semibold">{policy.name || definition.name}</h4>
        <code class="wrap-anywhere text-xs text-base-content/75">{definition.id}</code>
        {#if definition.version}
          <span class="wrap-anywhere text-xs text-base-content/75">{m.version()} {definition.version}</span>
        {/if}
        <span class="font-mono text-xs text-base-content/75">run_policy[{policy.index}]</span>
      </div>
      {#if definition.data_requirements?.length}
        <dl class="mt-1 text-xs text-base-content/80">
          <dt class="inline font-medium">{m.factor_params_data()} · </dt>
          {#each definition.data_requirements as requirement, index (index)}
            <dd class="wrap-anywhere inline">
              {index ? ' / ' : ''}{[requirement.source, requirement.timeframe, requirement.fields.join(', ')].filter(Boolean).join(' · ')}
            </dd>
          {/each}
        </dl>
      {/if}

      {#if definition.parameters?.length}
        {#key JSON.stringify(policy.values)}
          <form class="mt-3" oninput={markEdited} onsubmit={(event) => apply(event, policy)}>
            <fieldset disabled={saving}>
              <div class="factor-fields grid gap-x-4 gap-y-3">
                {#each definition.parameters as parameter, index (parameter.name)}
                  {@const fieldId = `${id}-${policy.index}-${index}`}
                  {@const value = policy.values[parameter.name] ?? parameter.default}
                  {@const numeric = parameter.type === 'integer' || parameter.type === 'number'}
                  <div class="min-w-0">
                    <div class={parameter.type === 'boolean' ? 'flex min-h-8 items-center gap-2' : 'space-y-1'}>
                      <label class="wrap-anywhere block text-sm font-medium" for={fieldId}>{parameter.name}</label>
                      {#if parameter.type === 'boolean'}
                        <input id={fieldId} name={parameter.name} aria-describedby={fieldId + '-help'}
                          class="checkbox checkbox-sm shrink-0" type="checkbox" checked={value === true} />
                      {:else if parameter.choices?.length}
                        <select id={fieldId} name={parameter.name} aria-describedby={fieldId + '-help'} class="select select-sm w-full">
                          {#if parameter.default === undefined}
                            <option value="" selected={value === undefined || value === ''}>{m.factor_params_no_override()}</option>
                          {/if}
                          {#each parameter.choices as choice (choice)}
                            {#if choice !== '' || parameter.default !== undefined}
                              <option value={choice} selected={choice === value}>{choice}</option>
                            {/if}
                          {/each}
                        </select>
                      {:else}
                        <input id={fieldId} name={parameter.name} aria-describedby={fieldId + '-help'}
                          class="input input-sm w-full tabular-nums" type={numeric ? 'number' : 'text'}
                          value={value === undefined ? '' : String(value)}
                          min={parameter.minimum} max={parameter.maximum}
                          step={numeric ? (parameter.type === 'integer' ? 1 : 'any') : undefined}
                          required={numeric && value !== undefined} />
                      {/if}
                    </div>
                    <p id={fieldId + '-help'} class="wrap-anywhere mt-1 text-xs text-base-content/75">
                      {parameter.description}
                      {#if numeric && parameter.minimum !== undefined && parameter.maximum !== undefined}
                        <span class="whitespace-nowrap tabular-nums">{parameter.minimum}–{parameter.maximum}</span>
                      {:else if numeric && parameter.minimum !== undefined}
                        <span class="whitespace-nowrap tabular-nums">≥ {parameter.minimum}</span>
                      {:else if numeric && parameter.maximum !== undefined}
                        <span class="whitespace-nowrap tabular-nums">≤ {parameter.maximum}</span>
                      {/if}
                    </p>
                  </div>
                {/each}
              </div>
              <div class="mt-3 flex flex-wrap items-center justify-end gap-2">
                {#if invalidPolicy === policy.index}
                  <p class="text-sm text-error" role="alert">{m.factor_params_invalid()}</p>
                {/if}
                <button class="btn btn-outline btn-sm">{m.factor_params_apply()}</button>
              </div>
            </fieldset>
          </form>
        {/key}
      {/if}
    </article>
  {/each}
</div>

<style>
  .factor-fields {
    grid-template-columns: repeat(auto-fit, minmax(min(100%, 12rem), 1fr));
  }
</style>
