<script lang="ts">
  import { page } from '$app/state';
  import Icon from '$lib/Icon.svelte';
  import {ctx, save, acc, loadAccounts, activeAcc} from '$lib/dash/store';
  import type { BotAccount, BotTicket } from '$lib/dash/types';
  import * as m from '../../lib/paraglide/messages.js';
  import { alerts } from '$lib/stores/alerts';
  import AddBot from '$lib/dash/AddBot.svelte';
  import Modal from '$lib/kline/Modal.svelte';
  import {site} from '$lib/stores/site';
  import {localizeHref} from "$lib/paraglide/runtime";
  import {onMount, setContext} from "svelte";
  import {themeMode, setThemeMode, type ThemeMode} from '$lib/stores/theme';
  import { factorMenuEnabled } from '$lib/results/live-api';
  import AgentPanel from '$lib/agent/AgentPanel.svelte';
  import Palette from '../../lib/palette/Palette.svelte';
  import { agentContext, agentScope, pageContext, type PageContext, type SetAgentContext } from '$lib/agent/api';
  import { approvalList, refreshApprovals, resetApprovals } from '$lib/dash/approvals';

  const pendingApprovals = $derived($approvalList?.data?.enabled ? $approvalList.data.pending_count : 0);
  const apiReady = $derived($site.apiReady);
  $effect(() => {
    resetApprovals();
    if (!apiReady || !$acc.token || !$acc.account) return;
    const refresh = () => { void refreshApprovals(); };
    refresh();
    window.addEventListener('focus', refresh);
    const timer = window.setInterval(refresh, 30_000);
    return () => {
      window.removeEventListener('focus', refresh);
      window.clearInterval(timer);
      resetApprovals();
    };
  });
  import { diagnosticScope, matchesDiagnosticScope } from '$lib/dash/diagnostics';

  let showAgent = $state(false);
  let agentButton = $state<HTMLButtonElement>();
  let selection = $state<Partial<PageContext>>({});
  setContext<SetAgentContext>(agentContext, (value) => { selection = value; });
  function closeAgent() {
    showAgent = false;
    agentButton?.focus();
  }

  let { children } = $props();
  const themeOptions: { key: ThemeMode; text: () => string }[] = [
    { key: 'light', text: () => m.theme_light() },
    { key: 'dark', text: () => m.theme_dark() },
    { key: 'system', text: () => m.theme_system() },
  ];
  let collapsed = $state(false);
  let showAddBot = $state(false);
  let accountsLoaded = $state(false);
  const linkScope = $derived(typeof window !== 'undefined' ? diagnosticScope(page.url.searchParams) : undefined);
  const scopeReady = $derived(!linkScope || (
    accountsLoaded && $acc.token && matchesDiagnosticScope(linkScope, $acc)
  ));
  $effect(() => {
    if (!accountsLoaded || !linkScope || scopeReady) return;
    const target = $ctx.accounts.find(candidate => candidate.token && matchesDiagnosticScope(linkScope, candidate));
    if (target) {
      $site.apiHost = target.url;
      activeAcc(target);
    }
  });
  $site.apiReady = false;

  // 检查是否在iframe中
  function checkIfInIframe() {
    try {
      $site.isInIframe = window.self !== window.top;
    } catch (e) {
      $site.isInIframe = true;
    }
  }
  
  const menuItems = $derived([
    { path: localizeHref('/dash/board'), icon: 'home', text: m.home() },
    { path: localizeHref('/dash/strat_job'), icon: 'square-stack-3', text: m.strat_job() },
    { path: localizeHref('/dash/order'), icon: 'number-list', text: m.order() },
    { path: localizeHref('/dash/exec'), icon: 'tool', text: m.exec_title() },
    { path: localizeHref('/dash/risk'), icon: 'chart-bar', text: m.exec_risk_title() },
    ...($factorMenuEnabled ? [{ path: localizeHref('/dash/factor'), icon: 'chart-bar', text: m.factor_title() }] : []),
    { path: localizeHref('/dash/approvals'), icon: 'clock', text: m.approvals_title(), pending: pendingApprovals },
    { path: localizeHref('/dash/inspect'), icon: 'document-text', text: m.inspect_title() },
    { path: localizeHref('/dash/audit'), icon: 'document-text', text: m.live_audit() },
    { path: localizeHref('/dash/log'), icon: 'document-text', text: m.logs() },
    { path: localizeHref('/dash/kline'), icon: 'chart-bar', text: m.kline() },
    { path: localizeHref('/dash/series'), icon: 'chart-bar', text: m.data() },
    { path: localizeHref('/dash/perf'), icon: 'calender', text: m.perf() },
    { path: localizeHref('/dash/setting'), icon: 'setting', text: m.config() },
    { path: localizeHref('/dash/agent'), icon: 'academic', text: m.agent_settings_title() },
    { path: localizeHref('/dash/rebate'), icon: 'dollar', text: m.rebate(), hideInDryRun: true },
    { path: localizeHref('/dash/tool'), icon: 'tool', text: m.tools(), hideInDryRun: true },
  ].filter(item => $acc.env !== 'dry_run' || !item.hideInDryRun));

  function clickAccount(acc: BotAccount) {
    activeAcc(acc)
    if (linkScope) location.replace(page.url.pathname);
    else location.reload();
  }
  
  function loginOk(info: BotTicket) {
    const num = Object.keys(info.accounts!).length
    alerts.success(`${m.add_bot_ok()}: ${info.name} (${num} accounts)`);
    showAddBot = false;
  }

  function toggleCollapse(){
    collapsed = !collapsed;
    setTimeout(() => {
      window.dispatchEvent(new Event('resize'));
    }, 500)
  }

  onMount(() => {
    let active = true;
    collapsed = window.matchMedia('(max-width: 767px)').matches;
    checkIfInIframe();
    loadAccounts().then(() => {
      if (!active) return;
      $site.apiHost = $acc.url;
      $site.liveChart = true;
      $site.apiReady = true;
      $site.apiReadyCbs.forEach(cb => cb());
      $site.apiReadyCbs = [];
      accountsLoaded = true;
    });
    return () => {
      active = false;
      $site.liveChart = false;
    };
  });
</script>

<Modal title={m.add_bot()} bind:show={showAddBot} buttons={[]}>
  <AddBot newBot={loginOk}/>
</Modal>

<div class="flex flex-1" onclick={() => $ctx.clickPage += 1}>
  <aside class="shrink-0 bg-base-200 text-base-content shadow-lg {collapsed ? 'w-16' : 'max-sm:fixed max-sm:inset-y-0 max-sm:left-0 max-sm:z-30 max-sm:overflow-y-auto w-44 md:w-64'} transition-all duration-300 border-r border-base-300">
    <div class="py-3 px-4 flex justify-center items-center border-b border-base-300">
      {#if !collapsed}
        <button type="button" class="btn btn-ghost btn-sm btn-square sm:hidden" aria-label={m.menu()}
          aria-expanded={true} onclick={toggleCollapse}>
          <Icon name="double-left" class="size-4" />
        </button>
      {/if}
      <a href={localizeHref("/dash")} class="text-lg font-semibold hover:text-primary transition-colors">
        {#if collapsed}
          <img src="/favicon.png" alt="logo" class="w-10 h-10 object-contain"/>
        {:else}
          <img src="/banbot.png" alt="logo" class="w-24 h-10 object-contain"/>
        {/if}
      </a>
    </div>
    
    <div class="flex justify-center pt-2" data-dashboard-palette>
      {#key JSON.stringify([$acc.id, $acc.url, $acc.account, $acc.token])}
        <Palette live host={$acc.url} account={$acc} ready={$site.apiReady} hasFactor={$factorMenuEnabled} />
      {/key}
    </div>
    <ul class="menu w-full menu-vertical py-2 px-1.5 gap-1">
      {#each menuItems as {path, icon, text, pending}}
        <li>
          <a
            href={path}
            onclick={() => { if (window.matchMedia('(width < 640px)').matches) collapsed = true; }}
            aria-label={pending ? `${text} (${m.approvals_pending_count({ count: pending })})` : text}
            title={collapsed ? (pending ? `${text} (${pending})` : text) : undefined}
            aria-current={page.url.pathname.includes(path) ? 'page' : undefined}
            class="rounded-md transition-all duration-200 {page.url.pathname.includes(path) ? 'bg-primary text-primary-content font-medium shadow-sm hover:bg-primary' : 'hover:bg-primary/20 hover:text-primary'}"
          >
            <span class="relative">
              <Icon name={icon} class="size-5" />
              {#if collapsed && pending}<span class="badge badge-warning badge-xs absolute -top-1 -right-3" aria-hidden="true">{pending > 99 ? '99+' : pending}</span>{/if}
            </span>
            {#if !collapsed}
              <span class="ml-1.5 text-sm">{text}</span>
              {#if pending}<span class="badge badge-warning badge-sm" aria-hidden="true">{pending}</span>{/if}
            {/if}
          </a>
        </li>
      {/each}
    </ul>
  </aside> 
	
	<div class="min-w-0 flex-1 flex flex-col bg-base-100">
    {#if !$site.isInIframe}
    <header class="navbar bg-base-100 shadow-sm h-12 min-h-12 gap-1 px-2 sm:px-3 border-b border-base-200">
      <div class="navbar-start w-auto shrink-0">
        <button class="btn btn-ghost btn-sm btn-circle hover:bg-base-200 transition-colors"
          aria-label={m.menu()} aria-expanded={!collapsed} onclick={toggleCollapse}>
          <Icon name={collapsed ? 'double-right' : 'double-left'} class="w-4 h-4" />
        </button>
      </div>
      
      <div class="navbar-center min-w-0 flex-1 justify-center">
        <details class="dropdown dropdown-end min-w-0 max-w-full">
          <summary class="btn btn-ghost btn-sm max-w-full px-1.5 normal-case text-sm hover:bg-base-200" title={`${$acc.name}/${$acc.account}`}>
            <span class="min-w-0 truncate">{$acc.name+'/'+$acc.account}</span>
          </summary>
          <ul class="dropdown-content menu p-1.5 bg-base-100 rounded-md shadow-lg z-10 mt-1 w-48 border border-base-200">
            {#each $ctx.accounts as acc}
              <li>
                <a
                  class={`wrap-anywhere rounded-md py-1.5 px-3 text-sm hover:bg-base-200 transition-colors ${acc.id === $save.current ? 'bg-primary/90 text-primary-content' : ''}`}
                  onclick={() => clickAccount(acc)}
                >
                  {acc.name}/{acc.account}
                </a>
              </li>
            {/each}
          </ul>
        </details>
      </div>
      
      <div class="navbar-end w-auto shrink-0 gap-1 sm:gap-1.5">
        <details class="dropdown dropdown-end">
          <summary class="btn btn-ghost btn-sm btn-circle hover:bg-base-200" aria-label={m.theme()} title={m.theme()}>
            <Icon name="theme" class="w-4 h-4" />
          </summary>
          <ul class="dropdown-content menu p-1.5 bg-base-100 rounded-md shadow-lg z-10 mt-1 w-40 border border-base-200">
            {#each themeOptions as option}
              <li>
                <a class:active={$themeMode === option.key} onclick={() => setThemeMode(option.key)}>{option.text()}</a>
              </li>
            {/each}
          </ul>
        </details>
        <a href={localizeHref("/dash")} class="btn btn-ghost btn-sm max-sm:btn-square normal-case text-sm hover:bg-base-200"
          aria-label={m.bot_list()} title={m.bot_list()}>
          <Icon name="square-stack-3" class="size-4 sm:hidden"/><span class="hidden sm:inline">{m.bot_list()}</span>
        </a>
        <button class="btn btn-ghost btn-sm max-sm:btn-square normal-case text-sm hover:bg-base-200"
          aria-label={m.add_bot()} title={m.add_bot()} onclick={() => showAddBot = true}>
          <Icon name="plus" class="size-4 sm:hidden"/><span class="hidden sm:inline">{m.add_bot()}</span>
        </button>
        <button type="button" class="btn btn-ghost btn-sm btn-circle" title={m.agent_title()} aria-label={m.agent_title()}
          aria-expanded={showAgent} aria-controls={showAgent ? 'agent-panel' : undefined} bind:this={agentButton}
          disabled={!$acc.token} onclick={() => showAgent = !showAgent}><Icon name="academic" class="size-4"/></button>
      </div>
    </header>
    {/if}
		
    <div class="flex min-w-0 flex-1 flex-col-reverse lg:flex-row lg:items-start">
		<main class="flex-1 min-w-0 flex flex-col relative self-stretch">
      {#if scopeReady}
        {@render children()}
      {:else if accountsLoaded}
        <p class="p-4 text-error" role="alert">{m.diag_scope_unavailable()}</p>
      {:else}
        <p class="p-4" role="status">{m.loading()}</p>
      {/if}

			<!-- 悬浮菜单控制按钮 - 仅在iframe模式下显示 -->
			{#if $site.isInIframe}
			<button
				class="fixed bottom-4 left-4 z-50 btn btn-circle btn-primary shadow-lg hover:shadow-xl transition-all duration-200 hover:scale-105"
				aria-label={m.menu()} aria-expanded={!collapsed}
				onclick={toggleCollapse}
			>
				<Icon name={collapsed ? 'double-right' : 'double-left'} class="w-5 h-5" />
			</button>
			{/if}
		</main>
      {#if scopeReady && showAgent && $acc.token}
        {#key JSON.stringify([$acc.id, $acc.token])}
          <AgentPanel live={true} scope={agentScope($acc)} account={$acc.account} context={{ ...pageContext(page.url), ...selection }} close={closeAgent}/>
        {/key}
      {/if}
    </div>
	</div>
</div>
