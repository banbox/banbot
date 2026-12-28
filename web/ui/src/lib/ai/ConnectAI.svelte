<script lang="ts">
	import { onMount, tick } from 'svelte';
	import Icon from '$lib/Icon.svelte';
	import * as m from '$lib/paraglide/messages.js';
	import { getLocale, localizeHref } from '$lib/paraglide/runtime';
	import { acc } from '$lib/dash/store';
	import { Disclosure, Notice, PageHeader, Panel, Tip } from '$lib/ui';
	import { aiApi } from './api';
	import {
		liveMcpOff,
		connectErrorKind,
		killSwitchOn,
		statusOf,
		levelsFor,
		parseCode,
		parseTokens,
		realAccountOf,
		type ClientId,
		type CodeResult,
		type ConnectErrorKind,
		type Level,
		type TokenRow
	} from './connect';
	import ClientPicker from './ClientPicker.svelte';
	import PromptBlock from './PromptBlock.svelte';
	import TokenTable from './TokenTable.svelte';
	import TryPhrases from './TryPhrases.svelte';
	import { errorText, levelDesc, levelLabel } from './text';

	let { live }: { live: boolean } = $props();
	const api = $derived(aiApi(live));
	const docs = $derived(`https://docs.banbot.site/${getLocale()}/advanced/ai_operate.html`);
	const mcpDocs = $derived(`https://docs.banbot.site/${getLocale()}/advanced/mcp.html`);

	let client = $state<ClientId>('claude-code');
	let level = $state<Level>('read');
	let ack = $state(false);
	let password = $state('');
	let label = $state('');
	let baseUrl = $state('');
	let busy = $state(false);
	let error = $state<ConnectErrorKind>();
	let result = $state<CodeResult>();
	let now = $state(Date.now());
	let connectedName = $state('');
	let baseline = new Set<string>();

	let rows = $state<TokenRow[]>([]);
	let loading = $state(true);
	let failed = $state(false);
	let mcpURL = $state<string>();
	let revoking = $state('');
	let revokeError = $state(false);
	let advOpen = $state(false);
	let realOff = $state<boolean>();
	let approvalsOff = $state(false);
	let killOn = $state(false);

	const admin = $derived(!live || $acc.role === 'admin');
	// 研究端没有开启 AI 连接时，服务端会拒绝（409）；提前说明并停用按钮
	let liveOff = $state(false);
	const modeOff = $derived(live ? liveOff : mcpURL === '');
	const needAck = $derived(level === 'trade' && !ack);
	const canGenerate = $derived(
		admin && !modeOff && !busy && !needAck && (!live || password.length > 0)
	);
	const address = $derived(result?.url || mcpURL || '');
	const expired = $derived(!!result && result.expiresAt <= now);

	$effect(() => {
		if (modeOff) advOpen = true;
	});

	onMount(() => {
		void loadTokens();
		if (live) void loadLiveState();
		const clock = setInterval(() => (now = Date.now()), 1000);
		return () => clearInterval(clock);
	});

	async function loadTokens(quiet = false) {
		if (!quiet) loading = true;
		const res = await api.tokens();
		liveOff = liveMcpOff(live, res);
		if (res.code === 200) {
			rows = parseTokens(res);
			if (!live) mcpURL = typeof res.mcp_url === 'string' ? res.mcp_url : undefined;
			failed = false;
		} else if (!quiet) {
			// an empty list, not a load failure, when the robot serves no AI connections at all
			failed = !liveOff;
		}
		loading = false;
	}

	async function loadLiveState() {
		const [approvals, kill] = await Promise.all([api.approvals(), api.killSwitch()]);
		if (approvals.code === 200 && realAccountOf(approvals) === true && approvals.enabled === false)
			realOff = true;
		if (approvals.code === 200) approvalsOff = approvals.enabled === false;
		if (kill.code === 200) killOn = killSwitchOn(kill);
	}

	async function generate() {
		if (!canGenerate) return;
		busy = true;
		error = undefined;
		const res = await api.createCode({
			level,
			client,
			lang: getLocale(),
			label,
			baseUrl,
			password
		});
		busy = false;
		const status = statusOf(res);
		const parsed = status === 200 ? parseCode(res) : undefined;
		if (!parsed) {
			error = status === 200 ? 'generic' : connectErrorKind(status, res.msg);
			return;
		}
		result = parsed;
		password = '';
		connectedName = '';
		baseline = new Set(rows.filter((r) => r.status === 'active').map((r) => r.id));
		now = Date.now();
		await tick();
		document.getElementById('ai-copy')?.focus({ preventScroll: true });
		document.getElementById('ai-result')?.scrollIntoView({ block: 'nearest', behavior: 'smooth' });
	}

	// 实盘端重新生成需要再输一次密码（已在成功后清空）
	function regenerate() {
		if (live && !password) document.getElementById('ai-password')?.focus();
		else void generate();
	}

	// 连接码有效期内每几秒看一眼列表：AI 连上后立刻告诉用户
	$effect(() => {
		if (!result || expired) return;
		const timer = setInterval(async () => {
			await loadTokens(true);
			const hit = rows.find((r) => r.status === 'active' && !baseline.has(r.id));
			if (hit) connectedName = hit.label || hit.id;
		}, 4000);
		return () => clearInterval(timer);
	});

	async function revoke(id: string) {
		revoking = id;
		revokeError = false;
		const res = await api.revoke(id);
		revoking = '';
		if (res.code === 200) await loadTokens(true);
		else revokeError = true;
	}

	const nextSteps = [m.ai_next_1, m.ai_next_2, m.ai_next_3];
</script>

<div class="bb-page bb-page-narrow">
	<PageHeader
		title={m.ai_title()}
		description={live ? m.ai_desc_live() : m.ai_desc_dev()}
		hint={m.ai_where()}
	>
		{#snippet actions()}
			<a class="btn btn-sm" href={docs} target="_blank" rel="noreferrer">
				<Icon name="book" class="size-4" />{m.ai_guide()}<Icon
					name="external"
					class="size-3.5 bb-subtle"
				/>
			</a>
		{/snippet}
	</PageHeader>

	{#if live && killOn}
		<div class="alert alert-soft alert-warning flex-wrap text-[0.8125rem]" role="status">
			<Icon name="alert" class="size-4 shrink-0" />
			<span class="min-w-0 flex-1">{m.ai_kill_on()}</span>
			<a class="link" href={localizeHref('/dash/ai/safety')}>{m.ai_kill_link()}</a>
		</div>
	{/if}

	<Panel title={m.ai_form_title()} titleId="ai-form">
		<form
			class="grid gap-5 lg:grid-cols-2 lg:gap-x-8"
			onsubmit={(e) => {
				e.preventDefault();
				void generate();
			}}
			aria-labelledby="ai-form"
		>
			<div class="flex min-w-0 flex-col gap-5">
				<ClientPicker bind:value={client} disabled={!admin || busy} />

				<fieldset class="m-0 min-w-0 border-0 p-0" disabled={!admin || busy}>
					<legend class="mb-1.5 p-0 text-[0.8125rem] font-medium">{m.ai_level_label()}</legend>
					<div class="rounded-md border border-base-300">
						{#each levelsFor(live) as l (l)}
							<label class="level">
								<input
									type="radio"
									name="ai-level"
									class="radio radio-sm radio-primary"
									value={l}
									bind:group={level}
									onchange={() => (ack = false)}
								/>
								<span class="min-w-0">
									<span class="font-medium">{levelLabel(l)}</span>
									<span class="ml-2 bb-muted">{levelDesc(l, live)}</span>
								</span>
							</label>
						{/each}
					</div>
				</fieldset>
				{#if live}
					<div class="-mt-2 max-w-[72ch] space-y-1 text-xs bb-muted">
						<p>{m.ux7_ai_never()}</p>
						<p>{m.ux7_ai_level_cap()}</p>
					</div>
				{/if}
			</div>

			<div class="flex min-w-0 flex-col gap-5">
				{#if !live}
					<Notice tone="warn" compact>
						<p>{m.ai_key_not_sandbox()}</p>
						<code class="mt-1 block w-fit max-w-full text-xs wrap-anywhere"
							>bot web --password &lt;password&gt;</code
						>
					</Notice>
				{/if}

				{#if live && level !== 'read'}
					<Notice tone="warn" compact>
						<p>{m.ux7_ai_applicant_note()}</p>
						{#if approvalsOff}<p>{m.ux7_ai_approvals_off()}</p>{/if}
						<a class="link" href={`${mcpDocs}#dry-run-approvals`} target="_blank" rel="noreferrer"
							>{m.ux7_ai_applicant_link()}</a
						>
					</Notice>
				{/if}

				{#if level === 'trade'}
					<Notice tone="warn" compact>
						<p>{m.ai_trade_note()}</p>
						{#if realOff}
							<p class="font-medium">{m.ai_trade_real_off()}</p>
						{/if}
						<label class="mt-1.5 flex cursor-pointer items-center gap-2">
							<input
								type="checkbox"
								class="checkbox checkbox-sm checkbox-primary"
								bind:checked={ack}
							/>
							{m.ai_trade_ack()}
						</label>
					</Notice>
				{/if}

				{#if live}
					<div class="space-y-1">
						<label class="text-[0.8125rem] font-medium" for="ai-password"
							>{m.ai_password_label()}<Tip text={m.ai_password_help()} /></label
						>
						<input
							id="ai-password"
							type="password"
							class="input input-sm w-full max-w-72"
							autocomplete="current-password"
							bind:value={password}
							disabled={!admin || busy}
							aria-invalid={error === 'password'}
						/>
					</div>
				{/if}

				{#if !admin}
					<p class="text-[0.8125rem] font-medium" role="status">{m.ai_admin_required()}</p>
				{:else if modeOff}
					<p class="max-w-[72ch] text-[0.8125rem] font-medium" role="status">
						{live ? m.ai_err_off_live() : m.ai_err_off_dev()}
					</p>
				{/if}

				<div class="flex flex-wrap items-center gap-3">
					<button type="submit" class="btn btn-primary btn-sm" disabled={!canGenerate}>
						{#if busy}<span class="loading loading-spinner loading-xs" aria-hidden="true"
							></span>{m.ai_generating()}
						{:else}{result ? m.ai_regenerate() : m.ai_generate()}{/if}
					</button>
					<div aria-live="polite">
						{#if error}<p class="text-[0.8125rem] text-error" role="alert">
								{error === 'forbidden' && live
									? m.ux7_ai_err_forbidden_live()
									: errorText(error, live)}
							</p>{/if}
					</div>
				</div>
			</div>
		</form>
	</Panel>

	{#if result}
		<section class="bb-panel" id="ai-result" aria-labelledby="ai-result-title">
			<div class="bb-panel-head">
				<h2 id="ai-result-title" class="bb-panel-title">{m.ai_prompt_title()}</h2>
			</div>
			<div class="bb-section">
				<PromptBlock {result} {now} {busy} onregenerate={regenerate} />
				{#if connectedName}
					<p class="mt-3 text-[0.8125rem] font-medium" role="status">
						<Icon
							name="check-circle"
							class="mr-1 inline size-4 align-text-bottom"
						/>{m.ai_connected({ name: connectedName })}
					</p>
				{/if}
			</div>
			<div class="bb-section">
				<h3 class="bb-section-title">{m.ai_next_title()}</h3>
				<ol class="m-0 list-decimal space-y-1 pl-5 text-[0.8125rem]">
					{#each nextSteps as step, _i (_i)}<li>{step()}</li>{/each}
				</ol>
			</div>
		</section>
	{/if}

	<TokenTable
		{rows}
		{loading}
		{failed}
		{revoking}
		{revokeError}
		onretry={() => loadTokens()}
		onrevoke={revoke}
	/>

	<Disclosure title={m.ai_try_title()} hint={m.ai_try_hint()} variant="panel">
		<TryPhrases {live} />
	</Disclosure>

	{#if live}
		<section class="bb-panel" aria-labelledby="ai-fleet">
			<div class="bb-section">
				<h2 id="ai-fleet" class="bb-section-title">{m.ai_fleet_title()}</h2>
				<p class="max-w-[72ch] text-[0.8125rem] bb-muted">{m.ai_fleet_desc()}</p>
				<a
					class="link mt-2 inline-flex items-center gap-1 text-[0.8125rem]"
					href={mcpDocs}
					target="_blank"
					rel="noreferrer"
				>
					{m.ai_fleet_link()}<Icon name="external" class="size-3.5" />
				</a>
			</div>
		</section>
	{/if}

	<Disclosure title={m.ai_adv_title()} variant="panel" bind:open={advOpen}>
		<div class="bb-panel-body space-y-4">
			<dl class="bb-dl">
				<dt>{m.ai_adv_address()}</dt>
				<dd>
					{#if address}<code class="text-xs">{address}</code>{:else}-{/if}
				</dd>
				<dt>{m.ai_adv_name()}</dt>
				<dd>
					{#if result?.serverName}<code class="text-xs">{result.serverName}</code>{:else}-{/if}
				</dd>
			</dl>
			<div class="space-y-1">
				<label class="text-[0.8125rem] font-medium" for="ai-label"
					>{m.ai_adv_label()}<Tip text={m.ai_adv_label_help()} /></label
				>
				<input
					id="ai-label"
					class="input input-sm w-full max-w-72"
					maxlength="64"
					bind:value={label}
					disabled={busy}
				/>
			</div>
			{#if live}
				<div class="space-y-1">
					<label class="text-[0.8125rem] font-medium" for="ai-base"
						>{m.ai_adv_base()}<Tip text={m.ai_adv_base_help()} /></label
					>
					<input
						id="ai-base"
						class="input input-sm w-full max-w-96"
						placeholder={$acc.url}
						bind:value={baseUrl}
						disabled={busy}
						inputmode="url"
						autocomplete="off"
						spellcheck="false"
					/>
				</div>
			{:else}
				<div class="space-y-1.5">
					<p class="max-w-[72ch] text-[0.8125rem] bb-muted">{m.ai_adv_enable()}</p>
					<code
						class="block w-fit max-w-full rounded bg-base-200 px-2.5 py-1.5 text-xs wrap-anywhere"
						>bot web --mcp</code
					>
				</div>
			{/if}
			<p class="max-w-[72ch] text-[0.8125rem] bb-muted">
				{m.ai_adv_manual()}
				<a class="link ml-1" href={localizeHref(live ? '/dash/agent' : '/agent')}
					>{m.ai_adv_manual_link()}</a
				>
			</p>
		</div>
	</Disclosure>
</div>

<style>
	.level {
		display: flex;
		align-items: baseline;
		gap: 0.625rem;
		padding: 0.5rem 0.75rem;
		font-size: 0.8125rem;
		cursor: pointer;
		transition: background-color 150ms var(--bb-ease);
	}
	.level + .level {
		border-top: 1px solid var(--color-base-300);
	}
	.level:hover {
		background: var(--bb-hover);
	}
	.level:has(:checked) {
		background: var(--bb-selected);
	}
	.level:has(:focus-visible) {
		outline: 2px solid var(--color-primary);
		outline-offset: -2px;
	}
	.level :global(.radio) {
		align-self: center;
		flex: none;
	}
	fieldset:disabled .level {
		opacity: 0.5;
		cursor: not-allowed;
	}
</style>
