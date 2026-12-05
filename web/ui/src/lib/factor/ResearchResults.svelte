<script lang="ts">
  import * as m from '$lib/paraglide/messages.js';
  import { researchArtifact, researchStatus } from './api';
  import {
    artifactKinds, artifactTitle, evaluationMetrics, nextOffset,
    type ArtifactKind, type ArtifactPage, type Run
  } from './workbench';

  let { id }: { id: string } = $props();
  let run = $state<Run>();
  let statusError = $state('');
  let retry = $state(0);
  let kind = $state<ArtifactKind>('summary');
  let offset = $state(0);
  let artifact = $state<ArtifactPage>();
  let artifactError = $state('');
  let artifactRetry = $state(0);
  const subsequentOffset = $derived(artifact ? nextOffset(offset, artifact) : undefined);

  const kindLabels = {
    summary: m.u5_factor_summary,
    evaluation: m.u5_factor_evaluation,
    portfolio: m.u5_factor_portfolio,
    panel: m.u5_factor_panel
  };

  $effect(() => {
    const runId = id;
    void retry;
    run = undefined;
    statusError = '';
    let active = true;
    let timer: ReturnType<typeof setTimeout>;

    async function poll() {
      try {
        const result = await researchStatus(runId);
        if (!active) return;
        run = result;
        if (result.status === 'running') timer = setTimeout(poll, 2000);
      } catch (error) {
        if (active) statusError = String((error as Error).message);
      }
    }

    void poll();
    return () => {
      active = false;
      clearTimeout(timer);
    };
  });

  $effect(() => {
    const status = run?.status;
    const runId = id;
    const selectedKind = kind;
    const pageOffset = offset;
    void artifactRetry;
    artifact = undefined;
    artifactError = '';
    if (status !== 'done') return;

    let active = true;
    researchArtifact(runId, selectedKind, pageOffset).then(
      (result) => { if (active) artifact = result; },
      (error: Error) => { if (active) artifactError = error.message; }
    );
    return () => { active = false; };
  });

  function selectKind(value: ArtifactKind) {
    kind = value;
    offset = 0;
  }

  function metric(value: number | null) {
    return value === null ? '–' : value.toLocaleString(undefined, { maximumSignificantDigits: 6 });
  }
</script>

<section id="factor-results" class="min-w-0 space-y-4 border-b border-base-300 pb-6" aria-labelledby="factor-results-heading">
  <div class="flex flex-wrap items-baseline justify-between gap-2">
    <h2 id="factor-results-heading" class="text-lg font-semibold">{m.u5_factor_results()}</h2>
    <span class="break-all font-mono text-sm text-base-content/70">{id}</span>
  </div>
  {#if statusError}
    <p role="alert" class="break-words text-error">{statusError}</p>
    <button class="btn btn-sm" onclick={() => retry++}>{m.u5_factor_retry()}</button>
  {:else if !run}
    <p role="status">{m.u5_factor_loading()}</p>
  {:else if run.status === 'running'}
    <p role="status">{m.u5_factor_running()}</p>
  {:else if run.status === 'failed'}
    <p role="alert" class="break-words text-error">{run.error || m.u5_factor_run_failed()}</p>
  {:else}
    <label class="flex flex-wrap items-center gap-2 text-sm">
      {m.u5_factor_artifact()}
      <select class="select select-sm w-auto max-w-full" value={kind}
        onchange={(event) => selectKind(event.currentTarget.value as ArtifactKind)}>
        {#each artifactKinds as value (value)}
          <option {value}>{kindLabels[value]()}</option>
        {/each}
      </select>
    </label>
    {#if artifactError}
      <p role="alert" class="break-words text-error">{artifactError}</p>
      <button class="btn btn-sm" onclick={() => artifactRetry++}>{m.u5_factor_retry()}</button>
    {:else if !artifact}
      <p role="status">{m.u5_factor_loading()}</p>
    {:else if !artifact.rows?.length}
      <p role="status">{m.u5_factor_empty_artifact()}</p>
    {:else}
      {#each artifact.rows as row, i}
        {@const title = artifactTitle(row) || m.u5_factor_record({ number: offset + i + 1 })}
        {@const metrics = kind === 'evaluation' ? evaluationMetrics(row) : []}
        <article class="min-w-0 space-y-2 border-t border-base-300 pt-3">
          <h3 class="break-words font-medium">{title}</h3>
          {#if metrics.length}
            <div class="max-w-full overflow-x-auto" role="region" aria-label={title} tabindex="0">
              <table class="table table-xs">
                <thead>
                  <tr>
                    <th>{m.u5_factor_column()}</th><th>{m.u5_factor_label()}</th>
                    <th>IC</th><th>Rank IC</th><th>{m.u5_factor_quintiles()}</th>
                  </tr>
                </thead>
                <tbody>
                  {#each metrics as entry}
                    <tr>
                      <td>{entry.column}</td><td>{entry.label}</td>
                      <td>{metric(entry.ic)}</td><td>{metric(entry.rankIC)}</td>
                      <td class="whitespace-nowrap">{entry.quintiles.map(metric).join(' / ') || '–'}</td>
                    </tr>
                  {/each}
                </tbody>
              </table>
            </div>
          {/if}
          <details open={kind === 'summary'}>
            <summary class="cursor-pointer text-sm">{m.u5_factor_json()}</summary>
            <pre class="mt-2 max-h-96 max-w-full overflow-auto rounded bg-base-200 p-3 text-xs" tabindex="0">{JSON.stringify(row, null, 2)}</pre>
          </details>
        </article>
      {/each}
    {/if}
    {#if offset > 0 || subsequentOffset !== undefined}
      <div class="flex flex-wrap gap-2">
        {#if offset > 0}
          <button class="btn btn-sm" onclick={() => offset = 0}>{m.u5_factor_first_page()}</button>
        {/if}
        {#if subsequentOffset !== undefined}
          <button class="btn btn-sm" onclick={() => { if (subsequentOffset !== undefined) offset = subsequentOffset; }}>
            {m.u5_factor_next_page()}
          </button>
        {/if}
      </div>
    {/if}
  {/if}
</section>
