<script lang="ts">
  import { onMount } from 'svelte';
  import { get } from 'svelte/store';
  import * as m from '$lib/paraglide/messages.js';
  import { goto } from '$app/navigation';
  import { localizeHref } from '$lib/paraglide/runtime';
  import Icon from '$lib/Icon.svelte';
  import Modal from '$lib/kline/Modal.svelte';
  import { EmptyState, PageHeader, Panel } from '$lib/ui';
  import ConnectBot from '$lib/dash/ConnectBot.svelte';
  import ExportPackage from '$lib/dash/ExportPackage.svelte';
  import { probeBot, type BotLink } from '$lib/dash/connect-net';
  import { activeAcc, ctx, loadBotAccounts, removeTicket, save } from '$lib/dash/store';
  import type { BotTicket } from '$lib/dash/types';
  import { alerts } from '$lib/stores/alerts';
  import { modals } from '$lib/stores/modals';

  const POLL_MS = 30_000;
  type Link = BotLink | 'checking';

  let showConnect = $state(false);
  let showExport = $state(false);
  let reloginTicket = $state<BotTicket | null>(null);
  let showRelogin = $state(false);
  let links = $state<Record<string, { link: Link; running?: boolean }>>({});
  let lastProbe = 0;

  const keyOf = (t: { url: string; user_name: string }) => `${t.url}|${t.user_name}`;

  function linkOf(t: BotTicket): Link {
    if (t.needs_login) return 'relogin';
    return links[keyOf(t)]?.link ?? 'checking';
  }

  function setNeedsLogin(t: BotTicket, value: boolean) {
    if (!!t.needs_login === value) return;
    save.update((s) => {
      const hit = s.tickets.find((x) => keyOf(x) === keyOf(t));
      if (hit) hit.needs_login = value;
      return s;
    });
  }

  async function probeOne(t: BotTicket) {
    if (t.needs_login) return;
    const result = await probeBot(t);
    links[keyOf(t)] = result;
    if (result.link === 'relogin') setNeedsLogin(t, true);
  }

  async function probeAll() {
    lastProbe = Date.now();
    await Promise.all(get(save).tickets.map(probeOne));
  }

  onMount(() => {
    void probeAll();
    const timer = window.setInterval(() => {
      if (document.visibilityState === 'visible') void probeAll();
    }, POLL_MS);
    const onVisible = () => {
      if (document.visibilityState === 'visible' && Date.now() - lastProbe > POLL_MS) void probeAll();
    };
    document.addEventListener('visibilitychange', onVisible);
    return () => {
      window.clearInterval(timer);
      document.removeEventListener('visibilitychange', onVisible);
    };
  });

  function connected(info: BotTicket) {
    alerts.success(`${m.add_bot_ok()}: ${info.name} (${Object.keys(info.accounts ?? {}).length} accounts)`);
    showConnect = false;
    showRelogin = false;
    reloginTicket = null;
    delete links[keyOf(info)];
    void probeOne(info);
  }

  function relogin(t: BotTicket) {
    reloginTicket = t;
    showRelogin = true;
  }

  async function openDashboard(t: BotTicket) {
    await loadBotAccounts(t);
    const mine = get(ctx).accounts.filter((a) => a.url === t.url);
    const target = mine.find((a) => a.id === get(save).current) ?? mine[0];
    if (!target) {
      relogin(t);
      return;
    }
    activeAcc(target);
    await goto(localizeHref('/dash/board'));
  }

  async function remove(t: BotTicket) {
    if (!(await modals.confirm(m.confirm_logout_bot()))) return;
    removeTicket(t);
    delete links[keyOf(t)];
  }

  function envLabel(env: string | undefined): string {
    return env === 'dry_run' ? m.env_dry_run() : env === 'prod' ? m.env_prod() : (env ?? '');
  }
  const statusText: Record<Link, () => string> = {
    checking: m.lb_status_checking, ok: m.lb_status_online, offline: m.lb_status_offline, relogin: m.lb_status_relogin,
  };
  const statusClass: Record<Link, string> = {
    checking: '', ok: 'badge-success', offline: 'badge-error', relogin: 'badge-warning',
  };
</script>

<div class="bb-page">
  <PageHeader title={m.lb_bots_title()} description={m.lb_bots_desc()}>
    {#snippet actions()}
      <button type="button" class="btn btn-sm" onclick={() => (showExport = true)}>
        <Icon name="download" class="size-4" />{m.lb_export_title()}
      </button>
      <button type="button" class="btn btn-sm {$save.tickets.length ? 'btn-primary' : ''}" onclick={() => (showConnect = true)}>
        <Icon name="plus" class="size-4" />{m.lb_connect_title()}
      </button>
    {/snippet}
  </PageHeader>

  {#if $save.tickets.length > 0}
    <Panel title={m.lb_bots_panel()} count={$save.tickets.length} flush>
      <table class="table table-sm">
        <thead>
          <tr>
            <th>{m.lb_col_bot()}</th>
            <th class="max-md:hidden">{m.lb_col_address()}</th>
            <th class="max-md:hidden">{m.account()}</th>
            <th class="max-md:hidden">{m.lb_col_env()}</th>
            <th>{m.status()}</th>
            <th class="w-0"><span class="sr-only">{m.actions()}</span></th>
          </tr>
        </thead>
        <tbody>
          {#each $save.tickets as ticket (keyOf(ticket))}
            {@const link = linkOf(ticket)}
            <tr>
              <td class="md:min-w-40">
                <div class="font-medium wrap-anywhere">{ticket.name || '-'}</div>
                <div class="text-xs bb-subtle wrap-anywhere">{m.username()}: {ticket.user_name || '-'}</div>
                <div class="mt-0.5 flex flex-wrap items-center gap-x-2 gap-y-0.5 md:hidden">
                  <span class="font-mono text-xs bb-muted wrap-anywhere">{ticket.url}</span>
                  {#if ticket.env}<span class="badge badge-soft badge-sm {ticket.env === 'dry_run' ? '' : 'badge-warning'}">{envLabel(ticket.env)}</span>{/if}
                </div>
              </td>
              <td class="font-mono text-xs bb-muted wrap-anywhere min-w-44 max-md:hidden">{ticket.url}</td>
              <td class="text-[0.8125rem] max-md:hidden">
                {#each Object.entries(ticket.accounts ?? {}) as [name, role] (name)}
                  <div class="whitespace-nowrap">{name} <span class="bb-subtle text-xs">{role}</span></div>
                {:else}-{/each}
              </td>
              <td class="max-md:hidden">
                {#if ticket.env}
                  <span class="badge badge-soft badge-sm {ticket.env === 'dry_run' ? '' : 'badge-warning'}">{envLabel(ticket.env)}</span>
                {:else}-{/if}
              </td>
              <td>
                <span class="badge badge-soft badge-sm whitespace-nowrap {statusClass[link]}" role="status">
                  {#if link === 'checking'}<span class="loading loading-spinner loading-xs" aria-hidden="true"></span>{/if}
                  {statusText[link]()}
                </span>
              </td>
              <td class="text-right whitespace-nowrap">
               <div class="flex flex-wrap justify-end gap-1 md:flex-nowrap">
                {#if link === 'relogin'}
                  <button type="button" class="btn btn-xs btn-primary" onclick={() => relogin(ticket)}>{m.lb_relogin()}</button>
                {:else}
                  <button type="button" class="btn btn-xs" disabled={link === 'offline'} onclick={() => openDashboard(ticket)}>
                    {m.lb_open_panel()}<Icon name="arrow-right" class="size-3.5" />
                  </button>
                {/if}
                <button type="button" class="btn btn-ghost btn-xs text-error" onclick={() => remove(ticket)}>
                  <Icon name="trash" class="size-3.5" />{m.remove()}
                </button>
               </div>
              </td>
            </tr>
          {/each}
        </tbody>
      </table>
      {#snippet footer()}
        <p class="mr-auto text-xs bb-subtle">{m.lb_bots_poll_note()}</p>
      {/snippet}
    </Panel>
  {:else}
    <Panel>
      <EmptyState icon="cpu" title={m.lb_empty_title()} description={m.lb_empty_desc()}>
        <button type="button" class="btn btn-sm btn-primary" onclick={() => (showExport = true)}>
          <Icon name="download" class="size-4" />{m.lb_export_title()}
        </button>
        <button type="button" class="btn btn-sm" onclick={() => (showConnect = true)}>
          <Icon name="plus" class="size-4" />{m.lb_empty_connect()}
        </button>
      </EmptyState>
    </Panel>
  {/if}
</div>

<Modal title={m.lb_connect_title()} width={460} bind:show={showConnect} buttons={[]}>
  <ConnectBot newBot={connected} />
</Modal>

<Modal title={m.lb_relogin()} width={440} bind:show={showRelogin} buttons={[]}>
  {#if reloginTicket}
    <ConnectBot relogin initial={{ url: reloginTicket.url, user: reloginTicket.user_name }} newBot={connected} />
  {/if}
</Modal>

<ExportPackage bind:show={showExport} />
