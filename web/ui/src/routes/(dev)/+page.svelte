<script lang="ts">
  import { goto } from '$app/navigation';
  import { onMount } from 'svelte';
  import Icon from '$lib/Icon.svelte';
  import {
    browserTaskStorage, checkNames, continuationTask, onboardingTaskHref, readOnboardingStatus,
    type CheckState
  } from '../../lib/dev/onboarding';
  import { getApi } from '../../lib/netio';
  import * as m from '../../lib/paraglide/messages.js';
  import { getLocale, localizeHref } from '$lib/paraglide/runtime';

  const checks = {
    data_dir: m.onboarding_data_dir,
    database: m.onboarding_database,
    market_data: m.onboarding_market_data,
    strategy: m.strategy,
    backtest: m.onboarding_first_backtest
  };
  const stateLabels: Record<CheckState, () => string> = {
    ready: m.onboarding_ready,
    missing: m.onboarding_missing,
    error: m.onboarding_error,
    blocked: m.onboarding_blocked
  };
  const stateClasses: Record<CheckState, string> = {
    ready: 'badge-success', missing: 'badge-warning', error: 'badge-error', blocked: 'badge-neutral'
  };

  let probing = $state(true);
  let loading = $state(true);
  let failure = $state<'access' | 'request'>();
  let status = $state<ReturnType<typeof readOnboardingStatus>>();
  let continuation = $state<Awaited<ReturnType<typeof continuationTask>>>();
  let revision = 0;

  async function refresh() {
    const current = ++revision;
    const active = () => current === revision;
    loading = true;
    status = undefined;
    failure = undefined;
    continuation = undefined;
    const response = await getApi('/dev/onboarding/status');
    if (!active()) return;
    status = readOnboardingStatus(response);
    loading = false;
    if (!status) {
      failure = response.code === 401 || response.code === 403 ? 'access' : 'request';
      return;
    }
    const task = await continuationTask(getApi, browserTaskStorage, status, active);
    if (active()) continuation = task;
  }

  onMount(() => {
    const current = revision;
    void getApi('/ping').then(response => {
      if (current !== revision) return;
      if (response.code === 200) {
        void goto(localizeHref('/dash'));
        return;
      }
      probing = false;
      void refresh();
    });
    return () => { revision++; };
  });
</script>

<div class="mx-auto w-full max-w-3xl min-w-0 space-y-5 px-4 py-6 sm:px-6 sm:py-10">
  {#if probing}
    <p role="status">{m.loading()}</p>
  {:else}
    <div class="flex flex-wrap items-center justify-between gap-3">
      <h1 class="text-2xl font-semibold">{m.onboarding_title()}</h1>
      <button type="button" class="btn btn-outline btn-sm" disabled={loading} onclick={refresh}>
        <Icon name="refresh" />{m.refresh()}
      </button>
    </div>

    {#if loading}
      <p role="status">{m.loading()}</p>
    {:else if failure}
      <p class="text-sm text-error" role="alert">
        {failure === 'access' ? m.onboarding_access() : m.onboarding_unavailable()}
      </p>
      <div class="flex flex-wrap gap-x-5 gap-y-2 text-sm">
        <a class="link link-primary" href="https://docs.banbot.site/{getLocale()}/guide/quick_local">
          {m.onboarding_install()}
        </a>
        {#if failure === 'request'}
          <a class="link link-primary" href={localizeHref('/setting')}>{m.onboarding_setup()}</a>
        {/if}
      </div>
    {:else if status}
      {#if status.setupOnly}
        <p class="alert alert-info text-sm" role="status">{m.onboarding_setup_only()}</p>
      {/if}
      {#if continuation}
        <div class="flex flex-wrap items-center justify-between gap-2 rounded-md border border-base-300 p-3">
          <p class="text-sm font-medium">{m.onboarding_resume()}</p>
          <a class="btn btn-primary btn-sm" href={localizeHref(onboardingTaskHref(continuation))}>
            {continuation.kind === 'download' ? m.wp15_download_task() : m.backtest()} #{continuation.id}
          </a>
        </div>
      {/if}

      <ol class="divide-y divide-base-300 border-y border-base-300">
        {#each checkNames as name (name)}
          <li class="grid min-w-0 gap-2 py-3 sm:grid-cols-[1fr_auto] sm:items-center">
            <div class="flex min-w-0 flex-wrap items-center gap-x-3 gap-y-1">
              <h2 class="font-medium">{checks[name]()}</h2>
              <span class={'badge badge-sm badge-soft ' + stateClasses[status[name]]}>
                {stateLabels[status[name]]()}
              </span>
            </div>
            <div class="flex flex-wrap items-center gap-x-4 gap-y-1 text-sm">
              {#if name === 'data_dir'}
                <a class="link link-primary" href="https://docs.banbot.site/{getLocale()}/guide/quick_local">
                  {m.onboarding_install()}
                </a>
              {:else if name === 'database'}
                <a class="link link-primary" href={localizeHref('/setting')}>{m.onboarding_setup()}</a>
              {:else if name === 'strategy'}
                <a class="link link-primary" href="https://github.com/banbox/banstrats">
                  {m.browse_example_strategy()}
                </a>
                {#if !status.setupOnly}
                  <a class="link link-primary" href={localizeHref('/strategy')}>{m.strategy()}</a>
                  <a class="link link-primary" href={localizeHref('/setting?tab=build')}>{m.build()}</a>
                {/if}
              {:else if !status.setupOnly && name === 'market_data'}
                <a class="link link-primary" href={localizeHref('/data')}>{m.onboarding_data_gaps()}</a>
              {:else if !status.setupOnly && name === 'backtest'}
                {#if status.backtest !== 'ready' && status.strategy === 'ready'}
                  <a class="link link-primary" href={localizeHref('/setting#setup-group-starter')}>{m.setup_first_strategy()}</a>
                {/if}
                <a class="link link-primary" href={localizeHref('/backtest/new')}>{m.onboarding_new_backtest()}</a>
              {/if}
            </div>
          </li>
        {/each}
      </ol>
    {/if}
  {/if}
</div>
