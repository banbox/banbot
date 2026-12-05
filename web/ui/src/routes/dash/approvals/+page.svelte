<script lang="ts">
  import { untrack } from 'svelte';
  import { browser } from '$app/env';
  import { page } from '$app/state';
  import { localizeHref } from '$lib/paraglide/runtime';
  import * as m from '$lib/paraglide/messages';
  import { acc } from '$lib/dash/store';
  import { site } from '$lib/stores/site';
  import { displayTimezone } from '$lib/stores/timezone';
  import { fmtDateStrTZ } from '$lib/dateutil';
  import { isApprovalID } from '$lib/dash/approval-id';
  import { canVerifyApproval, type ApprovalReconciliation } from '$lib/dash/approval-reconciliation';
  import { dashboardUser } from '$lib/dash/request-account';
  import {
    approvalList, decideApproval, getApproval, refreshApprovals, type Approval, type ApprovalDecision
  } from '$lib/dash/approvals';

  const listHref = $derived(localizeHref('/dash/approvals'));
  const selected = $derived(browser ? page.url.searchParams.get('id')?.toLowerCase() ?? null : null);
  const ready = $derived($site.apiReady && !!$acc.token && !!$acc.account);
  const session = $derived(JSON.stringify([$acc.url, $acc.account, $acc.token]));
  const user = $derived(dashboardUser($acc.token));
  const list = $derived($approvalList?.data);

  let detail = $state<Approval>();
  let detailSession = $state<string>();
  let detailCode = $state<number>();
  let password = $state('');
  let pendingDecision = $state.raw<{ session: string; decision: ApprovalDecision }>();
  let pendingRefresh = $state.raw<{ session: string }>();
  let notice = $state<{ kind: 'conflict' | 'denied' | 'uncertain'; decision: ApprovalDecision }>();
  let detailRequest = 0;

  const busy = $derived(pendingDecision?.session === session);
  const refreshing = $derived(pendingRefresh?.session === session);
  const currentDetail = $derived(detailSession === session && detail?.id === selected ? detail : undefined);
  const canDecide = $derived(ready && list?.enabled && list.can_approve && !!user &&
    currentDetail?.status === 'pending' && user !== currentDetail.applicant);
  const canVerify = $derived(ready && !!user && user !== currentDetail?.applicant &&
    canVerifyApproval(list?.can_verify, currentDetail?.reconciliation));

  const statuses = {
    pending: m.approvals_pending, rejected: m.approvals_rejected, expired: m.approvals_expired,
    stale: m.approvals_stale, dispatching: m.approvals_dispatching, succeeded: m.approvals_succeeded,
    failed: m.approvals_failed, partial: m.approvals_partial, unknown: m.approvals_unknown
  };

  const actions: Record<string, () => string> = {
    close_order: m.approvals_action_close, close_all_orders: m.approvals_action_close_all,
    force_enter: m.approvals_action_enter, set_job_params: m.approvals_action_params,
    enable_job: m.approvals_action_enable_job, disable_job: m.approvals_action_disable_job,
    pause_entries: m.approvals_action_pause, resume_entries: m.approvals_action_resume
  };

  const hubStatuses: Record<string, () => string> = {
    hub_pending: m.approvals_dispatching, hub_acknowledged: m.approvals_hub_acknowledged,
    hub_rejected: m.approvals_rejected, not_executed: m.approvals_reconciliation_not_executed,
    submitted: m.approvals_submitted, skipped: m.approvals_target_skipped,
    stale: m.approvals_stale, unknown: m.approvals_unknown
  };

  const reasons: Record<string, () => string> = {
    approval_expired: m.approvals_expired, authorization_changed: m.approvals_authorization_changed,
    dispatch_interrupted: m.approvals_dispatch_interrupted, execution_unconfirmed: m.approvals_execution_unconfirmed,
    preview_changed: m.approvals_preview_changed, remote_command_limit: m.approvals_remote_command_limit,
    targets_unconfirmed: m.approvals_targets_unconfirmed
  };

  const reconciliationConclusions = {
    executed: m.approvals_reconciliation_executed,
    not_executed: m.approvals_reconciliation_not_executed,
    needs_review: m.approvals_reconciliation_needs_review
  } satisfies Record<ApprovalReconciliation['conclusion'], () => string>;

  const reconciliationSources = {
    remote_idempotency: m.approvals_reconciliation_remote_idempotency,
    remote_audit: m.approvals_reconciliation_remote_audit,
    order_manager: m.approvals_reconciliation_order_manager,
    insufficient_evidence: m.approvals_reconciliation_insufficient_evidence
  } satisfies Record<ApprovalReconciliation['source'], () => string>;

  function detailHref(id: string) {
    return localizeHref('/dash/approvals?id=' + id);
  }

  function time(ms: number) {
    return fmtDateStrTZ(ms, undefined, $displayTimezone);
  }

  function entryPauseTime(ms: number) {
    return ms === 0 ? m.approvals_entries_active() : time(ms);
  }

  async function loadDetail(id: string) {
    const request = ++detailRequest;
    const activeSession = session;
    detail = undefined;
    detailCode = undefined;
    const response = await getApproval(id);
    if (request !== detailRequest || id !== selected || session !== activeSession) return;
    detail = response.item;
    detailSession = activeSession;
    detailCode = response.code;
  }

  $effect(() => {
    const id = selected;
    const activeSession = session;
    const canLoad = ready;
    untrack(() => {
      if (pendingDecision?.session !== activeSession) pendingDecision = undefined;
      if (pendingRefresh?.session !== activeSession) pendingRefresh = undefined;
      detailRequest++;
      detail = undefined;
      detailCode = undefined;
      password = '';
      notice = undefined;
      if (canLoad && activeSession && isApprovalID(id)) void loadDetail(id);
    });
    return () => { detailRequest++; };
  });

  async function refresh() {
    if (!ready || busy || refreshing) return;
    const pending = { session };
    pendingRefresh = pending;
    password = '';
    const id = selected;
    try {
      await Promise.all([refreshApprovals(), isApprovalID(id) ? loadDetail(id) : undefined]);
    } finally {
      if (pendingRefresh === pending) pendingRefresh = undefined;
    }
  }

  async function decide(decision: ApprovalDecision) {
    const id = selected;
    const allowed = decision === 'verify' ? canVerify : canDecide;
    if (!allowed || busy || refreshing || !password || !isApprovalID(id)) return;
    const activeSession = session;
    const request = detailRequest;
    const pending = { session: activeSession, decision };
    const confirmation = password;
    password = '';
    notice = undefined;
    pendingDecision = pending;
    try {
      const response = await decideApproval(id, decision, confirmation);
      if (session !== activeSession || pendingDecision !== pending) return;
      if (id === selected && request === detailRequest) {
        if (response.item) {
          detail = response.item;
        } else {
          const kind = response.code === 409 ? 'conflict' :
            response.code === 401 || response.code === 403 ? 'denied' : 'uncertain';
          notice = { kind, decision };
          await Promise.all([loadDetail(id), refreshApprovals()]);
          return;
        }
      }
      await Promise.all([
        refreshApprovals(),
        id === selected && request !== detailRequest ? loadDetail(id) : undefined
      ]);
    } finally {
      if (pendingDecision === pending) pendingDecision = undefined;
    }
  }

  function noticeText({ kind, decision }: NonNullable<typeof notice>) {
    if (kind === 'conflict') return m.approvals_conflict();
    if (decision === 'verify') return kind === 'denied' ? m.approvals_verify_denied() : m.approvals_verify_uncertain();
    return kind === 'denied' ? m.approvals_denied() : m.approvals_uncertain();
  }
</script>

{#snippet field(label: string, value: string | number | undefined)}
  {#if value !== undefined && value !== ''}
    <div class="min-w-0">
      <dt class="text-xs text-base-content/70">{label}</dt>
      <dd class="wrap-anywhere">{value}</dd>
    </div>
  {/if}
{/snippet}

{#snippet statusBadge(status: Approval['status'])}
  <span class="badge badge-sm {status === 'pending' || status === 'unknown' || status === 'partial' ? 'badge-warning'
    : status === 'succeeded' ? 'badge-success' : status === 'failed' || status === 'rejected' ? 'badge-error'
    : 'badge-ghost'}">{statuses[status]?.() ?? m.approvals_unknown()}</span>
{/snippet}

<section class="min-w-0 p-3 sm:p-4">
  <header class="mb-4 flex flex-wrap items-center justify-between gap-2">
    <div>
      <h1 class="text-lg font-semibold">{m.approvals_title()}</h1>
      {#if list?.enabled}
        <p class="text-sm text-base-content/70">{m.approvals_pending_count({ count: list.pending_count })}</p>
      {/if}
    </div>
    <button type="button" class="btn btn-sm" onclick={refresh} disabled={!ready || busy || refreshing}>{m.refresh()}</button>
  </header>

  {#if !ready && $site.apiReady}
    <p role="status" class="text-sm">{m.approvals_sign_in()}</p>
  {:else}
    <div class="grid min-w-0 gap-5 xl:grid-cols-[minmax(14rem,1fr)_minmax(0,2fr)]">
      <div class:order-2={selected !== null} class="min-w-0 xl:order-0">
        {#if !$approvalList}
          <p role="status" class="text-sm">{m.loading()}</p>
        {:else if !list}
          <p role="alert" class="text-sm text-error">{m.approvals_load_error()}</p>
        {:else if list.items.length}
          <ul class="divide-y divide-base-300 border-y border-base-300">
            {#each list.items as item (item.id)}
              <li>
                <a href={detailHref(item.id)} aria-current={selected === item.id ? 'true' : undefined}
                  class="block px-2 py-2.5 text-sm hover:bg-base-200 {selected === item.id ? 'bg-base-200' : ''}">
                  <div class="flex flex-wrap items-center justify-between gap-1.5">
                    <span class="min-w-0 wrap-anywhere font-medium">{actions[item.action]?.() ?? item.action}</span>
                    {@render statusBadge(item.status)}
                  </div>
                  <p class="mt-1 wrap-anywhere text-xs text-base-content/70">{item.account} · {item.applicant} · {time(item.created_at_ms)}</p>
                </a>
              </li>
            {/each}
          </ul>
        {:else if list.enabled}
          <p class="text-sm">{m.no_data()}</p>
        {/if}
        {#if list && !list.enabled}
          <p role="status" class="mt-2 text-sm">{m.approvals_disabled()}</p>
        {/if}
      </div>

      {#if selected !== null}
        <section class="min-w-0 xl:border-l xl:border-base-300 xl:pl-5" aria-labelledby="approval-review-title">
          <div class="mb-3 flex flex-wrap items-center justify-between gap-2">
            <h2 id="approval-review-title" class="font-semibold">{m.approvals_review()}</h2>
            <a class="link link-primary text-sm" href={listHref}>{m.approvals_back()}</a>
          </div>
          {#if notice}
            <p role="alert" class="mb-3 text-sm text-warning">
              {noticeText(notice)}
            </p>
          {/if}
          {#if !isApprovalID(selected)}
            <p role="alert" class="text-sm text-error">{m.approvals_bad_id()}</p>
          {:else if currentDetail}
            {@const item = currentDetail}
            <div class="mb-3 flex flex-wrap items-center gap-2">
              <span class="wrap-anywhere font-medium">{actions[item.action]?.() ?? item.action}</span>
              {@render statusBadge(item.status)}
            </div>
            <dl class="grid grid-cols-1 gap-x-4 gap-y-2 text-sm sm:grid-cols-2">
              {@render field(m.approvals_id(), item.id)}
              {@render field(m.approvals_node(), item.node)}
              {@render field(m.account(), item.account)}
              {@render field(m.approvals_applicant(), item.applicant)}
              {@render field(m.approvals_approver(), item.approver)}
              {@render field(m.approvals_created(), time(item.created_at_ms))}
              {@render field(m.approvals_expires(), time(item.expires_at_ms))}
              {@render field(m.approvals_approved_at(), item.approved_at_ms ? time(item.approved_at_ms) : undefined)}
              {@render field(m.approvals_dispatched_at(), item.dispatched_at_ms ? time(item.dispatched_at_ms) : undefined)}
              {@render field(m.approvals_completed_at(), item.completed_at_ms ? time(item.completed_at_ms) : undefined)}
              {@render field(m.approvals_reason(), item.reason && (reasons[item.reason]?.() ?? m.approvals_unknown()))}
            </dl>
            <div class="my-4 border-y border-base-300 py-3 text-sm">
              <h3 class="font-semibold">{m.approvals_preview()}</h3>
              <h4 class="mt-3 mb-1 text-xs text-base-content/70">{m.approvals_parameters()}</h4>
              <pre class="rounded bg-base-200 p-2 text-xs whitespace-pre-wrap wrap-anywhere">{JSON.stringify(item.preview.parameters, null, 2)}</pre>
              <h4 class="mt-3 mb-1 text-xs text-base-content/70">{m.approvals_notional()}</h4>
              <ul class="flex flex-wrap gap-x-4 gap-y-1">
                {#each Object.entries(item.preview.notional ?? {}) as [currency, amount] (currency)}
                  <li class="wrap-anywhere">{amount} {currency}</li>
                {:else}
                  <li>—</li>
                {/each}
              </ul>
              <h4 class="mt-3 mb-1 text-xs text-base-content/70">{m.approvals_targets()}</h4>
              <ul class="divide-y divide-base-300">
                {#each item.preview.targets ?? [] as target}
                  <li class="py-2">
                    <dl class="grid grid-cols-1 gap-x-4 gap-y-1.5 sm:grid-cols-3">
                      {@render field(m.order_id(), target.order_id)}
                      {@render field(m.pair(), target.pair)}
                      {@render field(m.strategy(), target.strategy)}
                      {@render field(m.timeframe(), target.timeframe)}
                      {@render field(m.approvals_notional(), target.notional === undefined ? undefined : `${target.notional} ${target.currency ?? ''}`)}
                      {#if (item.action === 'pause_entries' || item.action === 'resume_entries') &&
                        target.state && /^\d+$/.test(target.state)}
                        {@render field(m.approvals_entry_until(), entryPauseTime(Number(target.state)))}
                      {/if}
                    </dl>
                  </li>
                {:else}
                  <li>—</li>
                {/each}
              </ul>
            </div>
            {#if item.result || item.evidence?.length || item.status === 'unknown' || item.status === 'dispatching'}
              <div class="mb-4 text-sm">
                <h3 class="mb-2 font-semibold">{m.approvals_result()}</h3>
                {#if item.status === 'unknown' || item.status === 'dispatching'}
                  <p role="status" class="mb-2">{item.status === 'unknown' ? m.approvals_unknown_help() : m.approvals_dispatching_help()}</p>
                {/if}
                {#if item.result}
                  <dl class="grid grid-cols-1 gap-x-4 gap-y-2 sm:grid-cols-2">
                    {@render field(m.approvals_submitted(), typeof item.result.submitted === 'boolean'
                      ? (item.result.submitted ? m.approvals_yes() : m.approvals_no()) : item.result.submitted)}
                    {@render field(m.approvals_close_count(), item.result.close_count)}
                    {@render field(m.approvals_failed_count(), item.result.failed_count)}
                    {@render field(m.approvals_entry_until(), item.result.entry_until_ms === undefined
                      ? (item.action === 'resume_entries' && item.status === 'succeeded' ? entryPauseTime(0) : undefined)
                      : entryPauseTime(item.result.entry_until_ms))}
                  </dl>
                  {#if item.result.targets?.length}
                    <h4 class="mt-3 mb-1 text-xs text-base-content/70">{m.approvals_targets()}</h4>
                    <ul class="divide-y divide-base-300">
                      {#each item.result.targets as target}
                        <li class="py-2">
                          <dl class="grid grid-cols-1 gap-x-4 gap-y-1.5 sm:grid-cols-2">
                            {@render field(m.order_id(), target.order_id)}
                            {@render field(m.pair(), target.pair)}
                            {@render field(m.strategy(), target.strategy)}
                            {@render field(m.status(), hubStatuses[target.status]?.() ?? m.approvals_unknown())}
                          </dl>
                        </li>
                      {/each}
                    </ul>
                  {/if}
                {/if}
                {#if item.evidence?.length}
                  <h4 class="mt-3 mb-1 text-xs text-base-content/70">{m.approvals_hub_evidence()}</h4>
                  <ul class="divide-y divide-base-300">
                    {#each item.evidence as evidence (evidence.command_id)}
                      <li class="py-2">
                        <dl class="grid grid-cols-1 gap-x-4 gap-y-1.5 sm:grid-cols-2">
                          {@render field(m.approvals_command_id(), evidence.command_id)}
                          {@render field(m.order_id(), evidence.order_id)}
                          {@render field(m.status(), hubStatuses[evidence.status]?.() ?? m.approvals_unknown())}
                        </dl>
                      </li>
                    {/each}
                  </ul>
                {/if}
              </div>
            {/if}
            {#if item.reconciliation}
              {@const reconciliation = item.reconciliation}
              <div class="mb-4 border-t border-base-300 pt-3 text-sm">
                <h3 class="mb-2 font-semibold">{m.approvals_reconciliation()}</h3>
                <dl class="grid grid-cols-1 gap-x-4 gap-y-2 sm:grid-cols-2">
                  {@render field(m.approvals_reconciliation_conclusion(), reconciliationConclusions[reconciliation.conclusion]?.())}
                  {@render field(m.approvals_reconciliation_source(), reconciliationSources[reconciliation.source]?.())}
                  {@render field(m.approvals_reconciliation_checked_at(), time(reconciliation.checked_at_ms))}
                  {@render field(m.approvals_reconciliation_verified_by(), reconciliation.verified_by)}
                  {@render field(m.approvals_reconciliation_verified_at(), reconciliation.verified_at_ms
                    ? time(reconciliation.verified_at_ms) : undefined)}
                </dl>
              </div>
            {/if}
            {#if busy && pendingDecision?.decision === 'verify'}
              <p role="status" class="mb-2 text-sm">{m.approvals_verifying()}</p>
            {/if}
            {#if canDecide || canVerify}
              <form class="space-y-2" onsubmit={(event) => event.preventDefault()}>
                <label class="block text-sm" for="approval-password">{m.approvals_password({ user })}</label>
                <input id="approval-password" type="password" autocomplete="current-password" required
                  class="input input-sm w-full sm:max-w-xs" bind:value={password} disabled={busy || refreshing} />
                <div class="flex flex-wrap gap-2">
                  {#if canDecide}
                    <button type="button" class="btn btn-warning btn-sm" disabled={!password || busy || refreshing} onclick={() => decide('approve')}>{m.approvals_approve()}</button>
                    <button type="button" class="btn btn-outline btn-sm" disabled={!password || busy || refreshing} onclick={() => decide('reject')}>{m.approvals_reject()}</button>
                  {/if}
                  {#if canVerify}
                    <button type="button" class="btn btn-outline btn-sm" disabled={!password || busy || refreshing} onclick={() => decide('verify')}>{m.approvals_verify()}</button>
                  {/if}
                </div>
              </form>
            {:else if item.status === 'pending' && list?.enabled && user === item.applicant}
              <p class="text-sm" role="status">{m.approvals_self()}</p>
            {:else if item.status === 'pending' && list?.enabled && !list.can_approve}
              <p class="text-sm" role="status">{m.approvals_admin_required()}</p>
            {/if}
          {:else if detailCode !== undefined}
            <p role="alert" class="text-sm text-error">{detailCode === 404 ? m.approvals_not_found() : m.approvals_detail_error()}</p>
          {:else}
            <p role="status" class="text-sm">{m.loading()}</p>
          {/if}
        </section>
      {/if}
    </div>
  {/if}
</section>
