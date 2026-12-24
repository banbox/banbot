<script lang="ts">
	import { formatInstant } from '$lib/dateutil';
	import { fmtAmount } from '$lib/common';
	import { displayTimezone } from '$lib/stores/timezone';
	import { onMount, onDestroy } from 'svelte';
	import * as m from '$lib/paraglide/messages.js';
	import type { BotTicket } from '$lib/dash/types';
	import AddBot from '$lib/dash/AddBot.svelte';
	import ConnectBot from '$lib/dash/ConnectBot.svelte';
	import { alerts } from '$lib/stores/alerts';
	import { modals } from '$lib/stores/modals';
	import { ctx, save, loadAccounts, activeAcc, removeTicket } from '$lib/dash/store';
	import { localizeHref, getLocale } from '$lib/paraglide/runtime';
	import { goto } from '$app/navigation';
	import Icon from '$lib/Icon.svelte';
	import Modal from '$lib/kline/Modal.svelte';
	import { EmptyState, PageHeader, Panel, ThemeSwitch } from '$lib/ui';
	import type { BotAccount } from '$lib/dash/types';

	let showAdd = $state(false);
	let reloginTicket = $state<BotTicket | null>(null);
	let showRelogin = $state(false);
	// 独立模式下首次读取各账户状态期间显示骨架
	let loading = $state(true);
	/** AUTH_DATA payload posted by the embedding parent window. */
	interface PendingAuthData {
		dashKey?: string;
		username: string;
		env: string;
		market: string;
		name?: string;
		token?: string;
		accounts?: Record<string, string>;
	}
	let pendingAuthData: PendingAuthData | null = null;

	// iframe 通信状态管理
	let iframeCommStatus = $state({
		isInIframe: false,
		requestSent: false,
		authReceived: false,
		authProcessed: false,
		error: null as string | null,
		lastMessageTime: null as number | null,
		messageHistory: [] as Array<{ type: string; data: unknown; timestamp: number }>
	});

	function loginOk(info: BotTicket) {
		const num = Object.keys(info.accounts!).length;
		alerts.success(`${m.add_bot_ok()}: ${info.name} (${num} accounts)`);
		showAdd = false;
		showRelogin = false;
		reloginTicket = null;
		// drop the entries the sign-in just added so their status is read now, not on the next reload
		ctx.update((c) => {
			c.accounts = c.accounts.filter((a) => a.url !== info.url);
			return c;
		});
		loading = true;
		void loadAccounts(true).finally(() => (loading = false));
	}

	function relogin(ticket: BotTicket) {
		reloginTicket = ticket;
		showRelogin = true;
	}

	async function delTicket(ticket: BotTicket) {
		if (!(await modals.confirm(m.confirm_logout_bot()))) return;

		removeTicket(ticket);
		await loadAccounts(true);
	}

	// 某个登录凭证下的账户：优先用已读取状态的账户，读取完成前退回凭证里记录的账户名
	function ticketAccounts(
		ticket: BotTicket,
		accounts: BotAccount[]
	): (BotAccount | { account: string; role: string; pending: true })[] {
		const names = Object.entries(ticket.accounts ?? {}).sort(([a], [b]) => a.localeCompare(b));
		return names.map(
			([account, role]) =>
				accounts.find((item) => item.url === ticket.url && item.account === account) ?? {
					account,
					role,
					pending: true as const
				}
		);
	}

	function envLabel(env: string | undefined): string {
		return env === 'dry_run'
			? m.env_dry_run()
			: env === 'prod'
				? m.env_prod()
				: env === 'test'
					? m.env_test()
					: (env ?? '');
	}

	function fmtPnl(value: number | undefined): string {
		return fmtAmount(value, 2, 2);
	}

	function accStateText(status: string | undefined): string {
		switch (status) {
			case 'running':
				return m.running();
			case 'stopped':
				return m.stopped();
			case 'disconnected':
				return m.disconnected();
			case 'starting':
				return m.acc_starting();
			default:
				return m.live_unknown();
		}
	}

	function accStateClass(status: string | undefined): string {
		switch (status) {
			case 'running':
				return 'badge-success';
			case 'stopped':
				return 'badge-warning';
			case 'disconnected':
				return 'badge-error';
			case 'starting':
				return 'badge-info';
			default:
				return '';
		}
	}

	// 添加debug日志函数
	function logDebug(message: string, data?: unknown) {
		const timestamp = new Date().toISOString();
		console.debug(`[BOT-DASH] ${timestamp}: ${message}`, data || '');

		// 记录到消息历史
		iframeCommStatus.messageHistory.push({
			type: 'debug',
			data: { message, data },
			timestamp: Date.now()
		});

		// 保持历史记录在合理范围内
		if (iframeCommStatus.messageHistory.length > 20) {
			iframeCommStatus.messageHistory = iframeCommStatus.messageHistory.slice(-20);
		}
	}

	// 处理来自父窗口的消息
	function handleParentMessage(event: MessageEvent) {
		const timestamp = Date.now();
		iframeCommStatus.lastMessageTime = timestamp;

		logDebug('Received message from parent', {
			type: event.data.type,
			origin: event.origin,
			data: event.data
		});

		// 记录消息到历史
		iframeCommStatus.messageHistory.push({
			type: 'received',
			data: event.data,
			timestamp
		});

		if (event.data.type === 'AUTH_DATA') {
			// 接收到鉴权数据
			pendingAuthData = event.data.data;
			iframeCommStatus.authReceived = true;
			logDebug('Auth data received successfully', pendingAuthData);

			// 处理自动登录
			handleAutoLogin();

			// 通知父窗口鉴权成功
			if (window.parent) {
				const successMessage = {
					type: 'AUTH_SUCCESS'
				};
				window.parent.postMessage(successMessage, '*');
				logDebug('Sent AUTH_SUCCESS to parent', successMessage);
			}
		}
	}

	// 处理自动登录
	async function handleAutoLogin() {
		if (!pendingAuthData || !pendingAuthData.dashKey) {
			iframeCommStatus.error = m.dashm_embed_no_auth();
			logDebug('Auto login failed: missing auth data or dashKey', pendingAuthData);
			return;
		}

		try {
			logDebug('Starting auto login process', pendingAuthData);

			// 根据接收到的鉴权数据构造 BotTicket
			const ticket: BotTicket = {
				url: location.origin,
				user_name: pendingAuthData.username,
				env: pendingAuthData.env,
				market: pendingAuthData.market,
				name: pendingAuthData.name,
				token: pendingAuthData.token,
				accounts: pendingAuthData.accounts
			};

			logDebug('Constructed ticket', ticket);

			// 添加或更新票据到本地存储
			save.update((s) => {
				const existingIndex = s.tickets.findIndex((t) => t.url === ticket.url);
				if (existingIndex >= 0) {
					s.tickets[existingIndex] = ticket;
					logDebug('Updated existing ticket');
				} else {
					s.tickets.push(ticket);
					logDebug('Added new ticket');
				}
				return s;
			});

			// 创建账户信息并更新上下文
			const accounts: BotAccount[] = [];
			if (ticket.accounts) {
				for (const [account, role] of Object.entries(ticket.accounts)) {
					accounts.push({
						id: `${ticket.url}_${account}`,
						url: ticket.url,
						name: ticket.name || '',
						account: account,
						role: role,
						token: ticket.token || '',
						env: ticket.env || '',
						market: ticket.market || ''
					});
				}
			}

			logDebug('Created accounts', accounts);

			ctx.update((c) => {
				c.accounts = accounts;
				return c;
			});

			iframeCommStatus.authProcessed = true;
			logDebug('Auth processing completed successfully');

			// 激活第一个账户并跳转到 board
			if (accounts.length > 0) {
				activeAcc(accounts[0]);
				logDebug('Activated first account, navigating to board');
				await goto(localizeHref('/dash/board'));
			} else {
				// 如果没有账户，显示添加机器人界面
				logDebug('No accounts found, showing add bot interface');
				showAdd = true;
			}
		} catch (error) {
			const errorMessage = (error as Error).message;
			iframeCommStatus.error = errorMessage;
			logDebug('Auto login failed with error', error);

			if (window.parent) {
				const errorMsg = {
					type: 'AUTH_ERROR',
					error: errorMessage
				};
				window.parent.postMessage(errorMsg, '*');
				logDebug('Sent AUTH_ERROR to parent', errorMsg);
			}
		}
	}

	// 请求父窗口的鉴权数据
	function requestAuthFromParent() {
		if (iframeCommStatus.isInIframe && window.parent) {
			const requestMessage = {
				type: 'REQUEST_AUTH'
			};
			window.parent.postMessage(requestMessage, '*');
			iframeCommStatus.requestSent = true;
			logDebug('Sent REQUEST_AUTH to parent', requestMessage);
		} else {
			logDebug('Cannot request auth from parent', {
				isInIframe: iframeCommStatus.isInIframe,
				hasParent: !!window.parent
			});
		}
	}

	onMount(async () => {
		// 手动检测iframe状态（因为layout可能还没有设置）
		let isInIframe = false;
		try {
			isInIframe = window.self !== window.top;
		} catch {
			isInIframe = true;
		}

		iframeCommStatus.isInIframe = isInIframe;

		logDebug('Component mounted', { isInIframe });

		if (isInIframe) {
			logDebug('Running in iframe mode');
			// 在 iframe 中，监听父窗口消息
			window.addEventListener('message', handleParentMessage);

			// 请求鉴权数据
			requestAuthFromParent();

			// 设置超时检测
			setTimeout(() => {
				if (!iframeCommStatus.authReceived) {
					iframeCommStatus.error = m.dashm_embed_timeout();
					logDebug('Auth request timeout');
				}
			}, 10000);
		} else {
			logDebug('Running in standalone mode');
			// 不在 iframe 中，正常加载
			try {
				await loadAccounts(true);
			} finally {
				loading = false;
			}
		}
	});

	onDestroy(() => {
		if (iframeCommStatus.isInIframe) {
			window.removeEventListener('message', handleParentMessage);
			logDebug('Removed message event listener');
		}
	});
</script>

{#snippet step(label: string, done: boolean)}
	<dt>{label}</dt>
	<dd>
		<span class="badge badge-soft badge-sm {done ? 'badge-success' : 'badge-warning'}">
			{done ? m.dashm_embed_done() : m.dashm_embed_waiting()}
		</span>
	</dd>
{/snippet}

{#if iframeCommStatus.isInIframe}
	<!-- iframe 模式：登录信息由上级页面提供，这里只显示握手进度 -->
	<div class="bb-page bb-page-narrow">
		<PageHeader title={m.dashm_embed_title()} description={m.dashm_embed_desc()} />
		<Panel>
			<dl class="bb-dl">
				{@render step(m.dashm_embed_step_request(), iframeCommStatus.requestSent)}
				{@render step(m.dashm_embed_step_received(), iframeCommStatus.authReceived)}
				{@render step(m.dashm_embed_step_processed(), iframeCommStatus.authProcessed)}
				{#if iframeCommStatus.lastMessageTime}
					<dt>{m.dashm_embed_last_message()}</dt>
					<dd>{formatInstant(iframeCommStatus.lastMessageTime, 'HH:mm:ss', $displayTimezone)}</dd>
				{/if}
			</dl>
			{#if iframeCommStatus.error}
				<p class="mt-3 text-[0.8125rem] text-error" role="alert">{iframeCommStatus.error}</p>
			{/if}
		</Panel>
		<details class="text-[0.8125rem]">
			<summary class="cursor-pointer bb-muted">{m.dashm_embed_debug()}</summary>
			<div
				class="mt-2 max-h-60 overflow-y-auto rounded-md border border-base-300 bg-base-200 p-2 font-mono text-xs"
			>
				{#each iframeCommStatus.messageHistory.slice(-10) as msg, i (i)}
					<div
						class="border-b border-base-300 py-1 last:border-b-0 wrap-anywhere whitespace-pre-wrap"
					>
						<span class="bb-subtle"
							>{formatInstant(msg.timestamp, 'HH:mm:ss', $displayTimezone)}</span
						>
						[{msg.type.toUpperCase()}] {JSON.stringify(msg.data, null, 2)}
					</div>
				{/each}
			</div>
		</details>
	</div>
{:else}
	<!-- 独立模式：机器人列表 -->
	<div class="flex min-h-dvh flex-col bg-[var(--bb-ground)]">
		<header
			class="sticky top-0 z-20 flex h-[var(--bb-topbar-h)] flex-none items-center gap-2 border-b border-base-300 bg-base-100 px-4 max-sm:px-3"
		>
			<a href={localizeHref('/dash')} aria-label="Banbot" class="mr-auto flex items-center">
				<img src="/banbot.png" alt="Banbot" class="h-7 w-auto" />
			</a>
			<a class="btn btn-ghost btn-sm" href={localizeHref('/')}>{m.nav_dev_workbench()}</a>
			<ThemeSwitch />
			<button
				type="button"
				class="btn btn-sm {$save.tickets.length ? 'btn-primary' : ''}"
				onclick={() => (showAdd = true)}
			>
				<Icon name="plus" class="size-4" />{m.add_bot()}
			</button>
		</header>

		<main class="bb-page bb-page-mid">
			<PageHeader title={m.bot_list()} description={m.dashm_bots_desc()} />

			{#if $save.tickets.length > 0}
				<Panel title={m.trading_accounts()} count={$ctx.accounts.length || undefined} flush>
					<table class="table table-sm">
						<thead>
							<tr>
								<th>{m.account()}</th>
								<th>{m.role()}</th>
								<th>{m.status()}</th>
								<th class="num">{m.today_done()}</th>
								<th class="num">{m.hold_pos()}</th>
								<th class="w-0"><span class="sr-only">{m.actions()}</span></th>
							</tr>
						</thead>
						{#each $save.tickets as ticket (ticket.url + '|' + ticket.user_name)}
							{@const rows = ticketAccounts(ticket, $ctx.accounts)}
							<tbody>
								<tr class="bb-bot-row">
									<th colspan="5" scope="rowgroup">
										<div class="flex min-w-0 flex-wrap items-center gap-x-3 gap-y-1">
											<span class="text-sm font-semibold text-base-content wrap-anywhere"
												>{ticket.name || '-'}</span
											>
											{#if ticket.env}
												<span
													class="badge badge-soft badge-sm {ticket.env === 'dry_run'
														? ''
														: 'badge-error'}">{envLabel(ticket.env)}</span
												>
											{/if}
											{#if ticket.needs_login}
												<span class="badge badge-soft badge-sm badge-warning"
													>{m.lb_status_relogin()}</span
												>
												<button
													type="button"
													class="btn btn-xs btn-primary"
													onclick={() => relogin(ticket)}>{m.lb_relogin()}</button
												>
											{/if}
											<span class="font-mono text-xs font-normal bb-muted wrap-anywhere"
												>{ticket.url}</span
											>
											<span class="text-xs font-normal bb-subtle wrap-anywhere"
												>{m.username()}: {ticket.user_name || '-'}</span
											>
										</div>
									</th>
									<th class="text-right">
										<button
											type="button"
											class="btn btn-ghost btn-xs text-error whitespace-nowrap"
											onclick={() => delTicket(ticket)}
										>
											<Icon name="trash" class="size-3.5" />{m.remove()}
										</button>
									</th>
								</tr>
								{#if ticket.needs_login}
									<tr>
										<td colspan="6" class="text-[0.8125rem] bb-muted">{m.lb_relogin_row()}</td>
									</tr>
								{:else}
									{#each rows as row (row.account)}
										<tr>
											<td class="font-medium whitespace-nowrap">{row.account}</td>
											<td class="bb-muted">{row.role}</td>
											{#if 'pending' in row}
												{#if loading}
													<td><span class="skeleton block h-4 w-14"></span></td>
													<td class="num"><span class="skeleton ml-auto block h-4 w-16"></span></td>
													<td class="num"><span class="skeleton ml-auto block h-4 w-16"></span></td>
												{:else}
													<td
														><span class="badge badge-soft badge-sm whitespace-nowrap"
															>{m.live_unknown()}</span
														></td
													>
													<td class="num">-</td>
													<td class="num">-</td>
												{/if}
												<td></td>
											{:else}
												<td
													><span
														class="badge badge-soft badge-sm whitespace-nowrap {accStateClass(
															row.status
														)}">{accStateText(row.status)}</span
													></td
												>
												<td class="num">
													{#if row.dayDoneNum == null}-{:else}
														<span
															class:up={(row.dayDonePft ?? 0) > 0}
															class:down={(row.dayDonePft ?? 0) < 0}>{fmtPnl(row.dayDonePft)}</span
														>
														<span class="bb-subtle">({row.dayDoneNum})</span>
														{#if row.fxUnavailable?.length}
															<span
																class="badge badge-soft badge-warning badge-xs"
																title={m.mm_fx_unavailable_day({
																	currencies: row.fxUnavailable.join(', ')
																})}>{m.mm_rate_unavailable()}</span
															>
														{/if}
													{/if}
												</td>
												<td class="num">
													{#if row.dayOpenNum == null}-{:else}
														<span
															class:up={(row.dayOpenPft ?? 0) > 0}
															class:down={(row.dayOpenPft ?? 0) < 0}>{fmtPnl(row.dayOpenPft)}</span
														>
														<span class="bb-subtle">({row.dayOpenNum})</span>
													{/if}
												</td>
												<td class="text-right">
													{#if row.status !== 'disconnected'}
														<a
															class="btn btn-xs whitespace-nowrap"
															href={localizeHref('/dash/board')}
															onclick={() => activeAcc(row)}
														>
															{m.dashm_enter()}<Icon name="arrow-right" class="size-3.5" />
														</a>
													{/if}
												</td>
											{/if}
										</tr>
									{:else}
										<tr><td colspan="6" class="bb-muted">{m.dashm_no_accounts()}</td></tr>
									{/each}
								{/if}
							</tbody>
						{/each}
					</table>
				</Panel>
			{:else}
				<Panel>
					<EmptyState
						icon="cpu"
						title={m.dashm_no_bots_title()}
						description={m.dashm_no_bots_desc()}
					>
						<button type="button" class="btn btn-sm btn-primary" onclick={() => (showAdd = true)}>
							<Icon name="plus" class="size-4" />{m.add_bot()}
						</button>
						<a class="btn btn-sm btn-ghost" href={localizeHref('/')}>{m.nav_dev_workbench()}</a>
						<a
							class="btn btn-sm btn-ghost"
							href="https://docs.banbot.site/{getLocale()}"
							target="_blank"
							rel="noopener"
						>
							<Icon name="book" class="size-4" />{m.our_doc()}
						</a>
					</EmptyState>
				</Panel>
			{/if}

			{#if $save.tickets.length > 0}
				<p class="text-xs bb-subtle">
					{m.dash_help()}
					<a
						class="link link-primary"
						href="https://docs.banbot.site/{getLocale()}"
						target="_blank"
						rel="noopener">{m.our_doc()}</a
					>
				</p>
			{/if}
		</main>
	</div>

	<Modal title={m.lb_connect_title()} width={460} bind:show={showAdd} buttons={[]}>
		<AddBot newBot={loginOk} />
	</Modal>

	<Modal title={m.lb_relogin()} width={440} bind:show={showRelogin} buttons={[]}>
		{#if reloginTicket}
			<ConnectBot
				relogin
				initial={{ url: reloginTicket.url, user: reloginTicket.user_name }}
				newBot={loginOk}
			/>
		{/if}
	</Modal>
{/if}

<style>
	.bb-bot-row > th {
		background: var(--color-base-200);
		border-top: 1px solid var(--color-base-300);
		text-transform: none;
		letter-spacing: 0;
	}
	tbody:first-of-type > .bb-bot-row > th {
		border-top: 0;
	}
</style>
