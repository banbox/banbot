<script lang="ts">
  import { displayTimezone } from '$lib/stores/timezone';
  import { formatLogTimes } from '$lib/dateutil';
  import * as m from '../../lib/paraglide/messages.js'
  import Icon from '$lib/Icon.svelte';
  import {page} from '$app/state';
  let { children } = $props();
  import {site} from '$lib/stores/site';
  import {dev} from '$app/env';
  import {initWsConn} from '$lib/dev/websocket';
  import {alerts} from '$lib/stores/alerts';
  import { getApi } from '$lib/netio';
  import {getLocale, localizeHref} from "$lib/paraglide/runtime";
  import {clickCompile} from "$lib/dev/common";
  import { onMount, setContext, untrack } from 'svelte';
  import AgentPanel from '$lib/agent/AgentPanel.svelte';
  import Palette from '../../lib/palette/Palette.svelte';
  import { agentContext, pageContext, type PageContext, type SetAgentContext } from '$lib/agent/api';
  import { browserTaskStorage, rememberOnboardingTask, taskAtRoute } from '../../lib/dev/onboarding';

  $effect(() => {
    const task = taskAtRoute(page.route.id, page.url.searchParams);
    if (!task) return;
    let active = true;
    untrack(() => {
      const host = $site.apiHost;
      void rememberOnboardingTask(getApi, browserTaskStorage, task, () => active && $site.apiHost === host);
    });
    return () => { active = false; };
  });

  let showAgent = $state(false);
  let agentButton = $state<HTMLButtonElement>();
  let selection = $state<Partial<PageContext>>({});
  setContext<SetAgentContext>(agentContext, (value) => { selection = value; });
  function closeAgent() {
    showAgent = false;
    agentButton?.focus();
  }

  const menuGroups = [
    { label: m.nav_start(), items: [{ href: localizeHref('/'), label: m.home() }] },
    { label: m.nav_research(), items: [
      { href: localizeHref('/strategy'), label: m.strategy() },
      { href: localizeHref('/backtest'), label: m.backtest_history() },
      { href: localizeHref('/optimize'), label: m.optimize() },
      { href: localizeHref('/factor'), label: m.u5_factor_nav() },
    ] },
    { label: m.data(), items: [
      { href: localizeHref('/data'), label: m.data() },
      { href: localizeHref('/data/series'), label: m.palette_series() },
      { href: localizeHref('/data/series?view=export'), label: m.series_export_title() },
      { href: localizeHref('/data/diagnostics'), label: m.u4_diagnostics_nav() },
      { href: localizeHref('/data/diagnostics/audit'), label: m.u4_audit_title() },
    ] },
    { label: m.nav_run_deploy(), items: [{ href: localizeHref('/trade'), label: m.deploy_title() }] },
    { label: m.task_center(), items: [{ href: localizeHref('/tasks'), label: m.task_center() }] },
    { label: m.nav_settings_help(), items: [
      { href: localizeHref('/setting'), label: m.setting() },
      { href: localizeHref('/agent'), label: m.agent_settings_title() },
      { href: `https://docs.banbot.site/${getLocale()}/`, label: m.document() },
    ] },
  ];
  
  site.update((s) => {
    if(dev){
      s.apiHost = 'http://localhost:8000';
    }
    s.apiReady = true;
    return s;
  });
  
  onMount(() => {
    let active = true;
    void getApi('/dev/setup/mode').then(response => {
      if (active && response.code === 200 && response.setup_only === false) initWsConn();
    });
    return () => { active = false; };
  });
  
  let showLogs = $state(false);
  let logs = $state('');
  let lastStart: number | null = null;

  async function fetchLogs(end?: number) {
    const params = end ? { end } : {};
    const res = await getApi('/dev/logs', params);
    if (res.code === 200) {
      if (end) {
        logs = logs + res.data;
      } else {
        logs = res.data;
      }
      lastStart = res.start;
    } else {
      console.error('get logs failed', res);
      alerts.error(res.msg || 'get logs failed');
    }
  }

  function toggleLogs() {
    showLogs = !showLogs;
    if (showLogs && !logs) {
      fetchLogs();
    }
  }

</script>

<div class="flex flex-col min-h-screen">
  <nav class="navbar bg-base-100 shadow-md py-0 relative gap-1 px-2">
    <div class="navbar-start w-auto shrink-0">
      <a href={localizeHref("/")} class="text-xl font-bold text-primary">
        <img src="/banbot.png" alt="Banbot" class="w-14 sm:w-24 h-10 object-contain"/>
      </a>
      <Palette host={$site.apiHost} buildProject={clickCompile} openLogs={() => { if (!showLogs) toggleLogs(); }} />
    </div>
    
    <div class="navbar-center min-w-0 flex-1 justify-start xl:justify-center">
      <details class="dropdown xl:hidden">
        <summary class="btn btn-ghost btn-sm btn-square" aria-label={m.menu()}><Icon name="horz3"/></summary>
        <ul class="menu menu-sm dropdown-content flex-nowrap max-h-[70dvh] overflow-y-auto bg-base-100 rounded-box z-20 mt-2 w-52 p-2 shadow">
          {#each menuGroups as {label, items}}
            {#if items.length > 1}<li class="menu-title">{label}</li>{/if}
            {#each items as {href, label}}
              <li>{@render menuLink(href, label)}</li>
            {/each}
          {/each}
        </ul>
      </details>
      
      <ul class="menu menu-horizontal px-1 hidden xl:flex">
        {#each menuGroups as {label, items}}
          <li>
            {#if items.length === 1}
              {@render menuLink(items[0].href, label)}
            {:else}
              <details>
                <summary>{label}</summary>
                <ul class="z-20 min-w-max bg-base-100 shadow">
                  {#each items as {href, label}}
                    <li>{@render menuLink(href, label)}</li>
                  {/each}
                </ul>
              </details>
            {/if}
          </li>
        {/each}
      </ul>
    </div>
    
    <div class="navbar-end w-auto shrink-0">
      <div class="tooltip tooltip-bottom" data-tip={m.build()}>
        <button class="btn btn-ghost btn-circle" aria-label={m.build()} class:animate-spin={$site.building} onclick={clickCompile}>
          <Icon name="refresh" class={$site.compileNeed ? 'gradient size-6' : 'size-6'}/>
        </button>
      </div>
      <div class="tooltip tooltip-bottom" data-tip={m.logs()}>
        <button class="btn btn-ghost btn-circle" aria-label={m.logs()} onclick={toggleLogs}>
          <Icon name="document-text"/>
        </button>
      </div>
      <button type="button" class="btn btn-ghost btn-circle" title={m.agent_title()} aria-label={m.agent_title()}
        aria-expanded={showAgent} aria-controls={showAgent ? 'agent-panel' : undefined} bind:this={agentButton}
        onclick={() => showAgent = !showAgent}><Icon name="academic"/></button>
    </div>

    {#if $site.heavyProgress > 0 && $site.heavyProgress < 1 }
      <div class="absolute bottom-0 left-0 w-full">
        <progress class="progress progress-info w-full h-[2px] opacity-80" value={$site.heavyProgress} max=1></progress>
      </div>
    {/if}
  </nav>

  <!-- 添加日志抽屉 -->
  <div class="drawer drawer-end flex-1 flex flex-col">
    <input id="logs-drawer" type="checkbox" class="drawer-toggle" bind:checked={showLogs} />
    
    <div class="drawer-content flex-1 flex flex-col">
      <!-- 主页面内容 -->
      <div class="flex min-w-0 flex-1 flex-col-reverse lg:flex-row lg:items-start">
        <main class="flex min-w-0 flex-1 flex-col self-stretch">
          {@render children()}
        </main>
        {#if showAgent}
          <AgentPanel live={false} scope={`dev/${$site.apiHost}`} context={{ ...pageContext(page.url), ...selection }} close={closeAgent}/>
        {/if}
      </div>
    </div>
    
    <div class="drawer-side">
      <label for="logs-drawer" aria-label="close logs" class="drawer-overlay"></label>
      <div class="bg-base-200 w-full sm:w-2/3 h-full p-4 flex flex-col">
        <!-- 日志抽屉顶部按钮 -->
        <div class="flex justify-end gap-2 mb-4">
          <button class="btn btn-ghost btn-sm" 
                  onclick={() => lastStart && fetchLogs(lastStart)}>
            <Icon name="arrow-down"/>{m.load_more()}
          </button>
          <button class="btn btn-ghost btn-sm" 
                  onclick={() => fetchLogs()}>
            <Icon name="refresh"/>{m.refresh()}
          </button>
        </div>
        
        <!-- 日志内容 -->
        <pre class="flex-1 overflow-auto whitespace-pre-wrap break-all">{formatLogTimes(logs, $displayTimezone)}</pre>
      </div>
    </div>
  </div>
</div>

{#snippet menuLink(href: string, label: string)}
  <a href={href} class:text-primary={page.url.pathname.replace(/\/$/, '') === href.replace(/\/$/, '')}
    aria-current={page.url.pathname.replace(/\/$/, '') === href.replace(/\/$/, '') ? 'page' : undefined}
    onclick={event => event.currentTarget.closest('details')?.removeAttribute('open')}>{label}</a>
{/snippet}
