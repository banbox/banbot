<script lang="ts">
	import { onDestroy } from 'svelte';
	import * as m from '$lib/paraglide/messages.js';
	import Icon from '$lib/Icon.svelte';
	import Modal from '$lib/kline/Modal.svelte';
	import { getApi, postApi, withData } from '$lib/netio';
	import { site } from '$lib/stores/site';
	import { modals } from '$lib/stores/modals';
	import { get } from 'svelte/store';
	import {
		buildExportRequest,
		closeNeedsConfirm,
		defaultExportForm,
		fmtBytes,
		normalizeBuildStatus,
		resolveDownloadUrl,
		validateExportForm,
		type BuildStatus,
		type ExportCaptcha,
		type ExportFormErrors,
		type PackageRole
	} from '$lib/dash/export-package';

	let { show = $bindable(false) }: { show: boolean } = $props();

	interface Access {
		username: string;
		key: string;
		address_hint: string;
		connection_code: string;
	}
	type Phase = 'form' | 'starting' | 'building' | 'ready' | 'failed';

	const uid = $props.id();
	const POLL_MS = 1500;
	const MAX_POLL_FAILS = 5;
	const roles: PackageRole[] = ['read', 'trade', 'admin'];
	const roleName: Record<PackageRole, () => string> = {
		read: m.lb_role_read,
		trade: m.lb_role_trade,
		admin: m.lb_role_admin
	};
	const captchaOptions: { value: ExportCaptcha; label: () => string }[] = [
		{ value: 'pow', label: m.pw_opt_pow },
		{ value: 'turnstile', label: m.pw_opt_ts },
		{ value: 'none', label: m.pw_opt_none }
	];
	const roleDesc: Record<PackageRole, () => string> = {
		read: m.lb_role_read_desc,
		trade: m.lb_role_trade_desc,
		admin: m.lb_role_admin_desc
	};

	let form = $state(defaultExportForm());
	let errors = $state<ExportFormErrors>({});
	let phase = $state<Phase>('form');
	let submitError = $state('');
	// 访问密钥只保存在这里的内存里：不写 localStorage、不进 URL、不打日志，关闭即清除
	let access = $state<Access | null>(null);
	let taskId = $state('');
	let build = $state<BuildStatus | null>(null);
	let cancelling = $state(false);
	let pollLost = $state(false);
	let keyCopied = $state(false);
	let downloaded = $state(false);
	let copiedField = $state('');
	let copyError = $state('');
	let pollTimer: ReturnType<typeof setTimeout> | undefined;
	let copyTimer: ReturnType<typeof setTimeout> | undefined;
	let pollFails = 0;

	const downloadHref = $derived(
		build ? resolveDownloadUrl(get(site).apiHost, build.downloadUrl) : ''
	);

	function stopPolling() {
		if (pollTimer !== undefined) clearTimeout(pollTimer);
		pollTimer = undefined;
	}

	function resetAll() {
		stopPolling();
		clearTimeout(copyTimer);
		form = defaultExportForm();
		errors = {};
		phase = 'form';
		submitError = '';
		access = null;
		taskId = '';
		build = null;
		cancelling = false;
		pollLost = false;
		keyCopied = false;
		downloaded = false;
		copiedField = '';
		copyError = '';
		pollFails = 0;
	}

	// A reload loses the dialog's memory: continue the package the server still holds for it.
	let resumed = false;
	$effect(() => {
		if (!show) {
			resumed = false;
		} else if (!resumed) {
			resumed = true;
			void resume();
		}
	});

	async function resume() {
		if (phase !== 'form' || taskId) return;
		const rsp = await withData(postApi('/dev/deploy_package_resume', {}));
		const data = rsp.data as { task_id?: string; access?: Access } | undefined;
		if (rsp.code !== 200 || !data?.task_id || phase !== 'form') return;
		taskId = data.task_id;
		access = data.access ?? null;
		keyCopied = !access;
		phase = 'building';
		schedulePoll(0);
	}

	function release(dismiss: boolean) {
		if (taskId) void postApi('/dev/deploy_package_release', { id: taskId, dismiss });
	}

	onDestroy(() => {
		stopPolling();
		clearTimeout(copyTimer);
	});

	async function submit(e?: Event) {
		e?.preventDefault();
		if (phase === 'starting') return;
		errors = validateExportForm(form);
		submitError = '';
		if (Object.keys(errors).length) return;
		phase = 'starting';
		const rsp = await withData(postApi('/dev/deploy_package', buildExportRequest(form)));
		const data = rsp.data as { task_id?: string; access?: Access } | undefined;
		if (rsp.code !== 200 || !data?.task_id || !data.access) {
			phase = 'form';
			submitError =
				rsp.code === 409
					? m.lb_export_busy()
					: rsp.msg || m.connect_failed({ err: String(rsp.code) });
			return;
		}
		access = data.access;
		taskId = data.task_id;
		keyCopied = false;
		downloaded = false;
		build = null;
		pollFails = 0;
		pollLost = false;
		phase = 'building';
		schedulePoll(0);
	}

	function schedulePoll(delay: number) {
		stopPolling();
		const id = taskId;
		pollTimer = setTimeout(() => void poll(id), delay);
	}

	async function poll(id: string) {
		const rsp = await withData(getApi('/dev/deploy_package_status', { id }));
		if (id !== taskId || phase !== 'building') return;
		if (rsp.code !== 200 || !rsp.data) {
			pollFails++;
			pollLost = pollFails >= MAX_POLL_FAILS;
			schedulePoll(POLL_MS);
			return;
		}
		pollFails = 0;
		pollLost = false;
		build = normalizeBuildStatus(rsp.data);
		if (build.state === 'ready') {
			phase = 'ready';
			cancelling = false;
		} else if (build.state === 'failed') {
			phase = 'failed';
			cancelling = false;
		} else {
			schedulePoll(POLL_MS);
		}
	}

	async function cancelBuild() {
		if (!taskId || cancelling) return;
		cancelling = true;
		await postApi('/dev/deploy_package_cancel', { id: taskId });
		// 取消结果由状态轮询确认（failed + cancelled）
		schedulePoll(0);
	}

	function backToForm() {
		stopPolling();
		release(true);
		access = null;
		taskId = '';
		build = null;
		cancelling = false;
		phase = 'form';
		submitError = '';
	}

	async function copy(field: string, text: string, isKey: boolean) {
		copyError = '';
		let ok = false;
		try {
			await navigator.clipboard.writeText(text);
			ok = true;
		} catch {
			const ta = document.createElement('textarea');
			ta.value = text;
			ta.setAttribute('readonly', '');
			ta.style.position = 'fixed';
			ta.style.opacity = '0';
			document.body.appendChild(ta);
			ta.select();
			try {
				ok = document.execCommand('copy');
			} catch {
				ok = false;
			}
			ta.remove();
		}
		if (!ok) {
			copyError = m.lb_copy_failed();
			return;
		}
		if (isKey) {
			keyCopied = true;
			release(false);
		}
		copiedField = field;
		clearTimeout(copyTimer);
		copyTimer = setTimeout(() => (copiedField = ''), 1600);
	}

	async function requestClose() {
		const need = closeNeedsConfirm({
			hasAccess: !!access,
			building: phase === 'building' || phase === 'starting',
			keyCopied,
			downloaded
		});
		if (
			need &&
			!(await modals.confirm(need === 'building' ? m.lb_close_building() : m.lb_close_key()))
		)
			return;
		if (phase === 'building' && taskId) void postApi('/dev/deploy_package_cancel', { id: taskId });
		release(true);
		resetAll();
		show = false;
	}

	function selectAll(e: FocusEvent) {
		(e.currentTarget as HTMLInputElement).select();
	}

	const pct = $derived(Math.round((build?.progress ?? 0) * 100));
</script>

{#snippet copyRow(field: string, label: string, value: string, isKey: boolean)}
	<div class="flex flex-col gap-1 text-sm">
		<label class="bb-muted" for="{uid}-{field}">{label}</label>
		<div class="join w-full">
			<input
				id="{uid}-{field}"
				type="text"
				readonly
				{value}
				onfocus={selectAll}
				spellcheck="false"
				autocomplete="off"
				class="input input-sm join-item min-w-0 flex-1 font-mono"
			/>
			<button
				type="button"
				class="btn btn-sm join-item min-w-20"
				onclick={() => copy(field, value, isKey)}
			>
				{#if copiedField === field}
					<Icon name="check" class="size-3.5" />{m.copied()}
				{:else}
					<Icon name="doc-copy" class="size-3.5" />{m.copy()}
				{/if}
			</button>
		</div>
	</div>
{/snippet}

<Modal
	title={m.lb_export_title()}
	width={620}
	buttons={[]}
	bind:show={
		() => show,
		(v) => {
			if (v) show = true;
			else void requestClose();
		}
	}
>
	<div class="flex flex-col gap-4">
		{#if access || taskId}
			{#if access}
				<section class="flex flex-col gap-3" aria-labelledby="{uid}-access-title">
					<h4 id="{uid}-access-title" class="text-sm font-semibold">{m.lb_access_title()}</h4>
					<div class="alert alert-soft alert-warning py-2 text-[0.8125rem]" role="alert">
						<Icon name="alert" class="size-4" /><span>{m.lb_access_once()}</span>
					</div>
					<div class="grid gap-x-4 gap-y-3 sm:grid-cols-2">
						{@render copyRow('user', m.user_name(), access.username, false)}
						{#if access.address_hint}{@render copyRow(
								'addr',
								m.lb_url_label(),
								access.address_hint,
								false
							)}{/if}
					</div>
					{@render copyRow('key', m.lb_access_key(), access.key, true)}
					{@render copyRow('code', m.lb_access_code(), access.connection_code, true)}
					{#if copyError}<p class="text-error text-xs" role="alert">{copyError}</p>{/if}
				</section>
			{/if}

			<section
				class="flex flex-col gap-2 border-t border-base-300 pt-3"
				aria-labelledby="{uid}-build-title"
			>
				<h4 id="{uid}-build-title" class="text-sm font-semibold">{m.lb_build_title()}</h4>
				{#if phase === 'building'}
					<div aria-live="polite" class="flex flex-col gap-1.5">
						<div class="flex items-center justify-between gap-3 text-[0.8125rem]">
							<span class="bb-muted min-w-0 wrap-anywhere"
								>{cancelling ? m.lb_build_cancelling() : build?.message || ''}</span
							>
							<span class="num bb-muted">{pct}%</span>
						</div>
						<progress
							class="progress progress-primary w-full"
							value={pct}
							max="100"
							aria-label={m.lb_build_title()}
						></progress>
					</div>
					{#if pollLost}<p class="text-warning text-xs" role="alert">{m.lb_build_lost()}</p>{/if}
					<div class="flex justify-end">
						<button type="button" class="btn btn-sm" disabled={cancelling} onclick={cancelBuild}>
							{#if cancelling}<span class="loading loading-spinner loading-xs" aria-hidden="true"
								></span>{/if}
							{m.lb_build_cancel()}
						</button>
					</div>
				{:else if phase === 'ready' && build}
					<p class="flex flex-wrap items-center gap-x-3 gap-y-1 text-[0.8125rem]" role="status">
						<Icon name="check-circle" class="size-4 text-success" />
						<span>{m.lb_build_ready()}</span>
						<span class="bb-muted wrap-anywhere">{build.fileName}</span>
						{#if build.size}<span class="num bb-muted">{fmtBytes(build.size)}</span>{/if}
					</p>
					<div class="flex justify-end">
						<a
							class="btn btn-sm btn-primary"
							href={downloadHref}
							download={build.fileName || true}
							onclick={() => (downloaded = true)}
						>
							<Icon name="download" class="size-4" />{m.lb_download()}
						</a>
					</div>
					<div class="border-t border-base-300 pt-3">
						<h4 class="mb-1.5 text-sm font-semibold">{m.lb_steps_title()}</h4>
						<ol class="flex list-decimal flex-col gap-1 pl-5 text-[0.8125rem] bb-muted">
							<li>{m.lb_step_1()}</li>
							<li>{m.lb_step_2()}</li>
							<li>{m.lb_step_3()}</li>
							<li>{m.lb_step_4()}</li>
						</ol>
					</div>
				{:else if phase === 'failed' && build}
					<p
						class="text-[0.8125rem] wrap-anywhere"
						class:text-error={!build.cancelled}
						class:bb-muted={build.cancelled}
						role="alert"
					>
						{#if build.cancelled}{m.lb_build_cancelled()}{:else}<strong
								>{m.lb_build_failed()}</strong
							>{build.error ? `: ${build.error}` : ''}{/if}
					</p>
					<div class="flex justify-end gap-2">
						<button type="button" class="btn btn-sm" onclick={backToForm}
							>{m.lb_build_back()}</button
						>
						<button
							type="button"
							class="btn btn-sm btn-primary"
							onclick={() => {
								backToForm();
								void submit();
							}}>{m.lb_build_again()}</button
						>
					</div>
				{/if}
			</section>
		{:else}
			<form onsubmit={submit} class="flex flex-col gap-3" novalidate>
				<p class="text-[0.8125rem] bb-muted">{m.lb_export_desc()}</p>
				<div class="grid gap-x-4 gap-y-3 sm:grid-cols-2">
					<label class="flex flex-col gap-1 text-sm" for="{uid}-os">
						<span class="bb-muted">{m.lb_os()}</span>
						<select
							id="{uid}-os"
							class="select select-sm w-full"
							bind:value={form.os}
							data-autofocus
						>
							<option value="linux">Linux</option><option value="windows">Windows</option>
						</select>
					</label>
					<label class="flex flex-col gap-1 text-sm" for="{uid}-arch">
						<span class="bb-muted">{m.lb_arch()}</span>
						<select id="{uid}-arch" class="select select-sm w-full" bind:value={form.arch}>
							<option value="amd64">amd64</option><option value="arm64">arm64</option>
						</select>
					</label>
					<label class="flex flex-col gap-1 text-sm sm:col-span-2" for="{uid}-host">
						<span class="bb-muted">{m.lb_host_label()}</span>
						<input
							id="{uid}-host"
							type="text"
							class="input input-sm w-full"
							bind:value={form.serverHost}
							autocomplete="off"
							spellcheck="false"
							placeholder="bot.example.com"
							aria-describedby="{uid}-host-hint"
						/>
						<span id="{uid}-host-hint" class="bb-subtle text-xs">{m.lb_host_hint()}</span>
					</label>
					<label class="flex flex-col gap-1 text-sm" for="{uid}-port">
						<span class="bb-muted">{m.lb_port()}</span>
						<input
							id="{uid}-port"
							type="text"
							inputmode="numeric"
							class="input input-sm w-full"
							bind:value={form.port}
							aria-invalid={errors.port ? 'true' : undefined}
						/>
						{#if errors.port}<span class="text-error text-xs" role="alert"
								>{m.lb_port_invalid()}</span
							>{/if}
					</label>
					<label class="flex flex-col gap-1 text-sm" for="{uid}-user">
						<span class="bb-muted">{m.user_name()}</span>
						<input
							id="{uid}-user"
							type="text"
							class="input input-sm w-full"
							bind:value={form.username}
							autocomplete="off"
							aria-invalid={errors.username ? 'true' : undefined}
						/>
						{#if errors.username}<span class="text-error text-xs" role="alert"
								>{m.lb_username_invalid()}</span
							>{/if}
					</label>
					<label class="flex flex-col gap-1 text-sm sm:col-span-2" for="{uid}-role">
						<span class="bb-muted">{m.lb_role()}</span>
						<select
							id="{uid}-role"
							class="select select-sm w-full"
							bind:value={form.role}
							aria-describedby="{uid}-role-desc"
						>
							{#each roles as r (r)}<option value={r}>{roleName[r]()}</option>{/each}
						</select>
						<span id="{uid}-role-desc" class="bb-subtle text-xs">{roleDesc[form.role]()}</span>
					</label>
				</div>

				<div class="flex flex-col gap-2 border-t border-base-300 pt-3">
					<label class="flex cursor-pointer items-center gap-3 text-sm" for="{uid}-secrets">
						<input
							id="{uid}-secrets"
							type="checkbox"
							class="toggle toggle-sm"
							bind:checked={form.includeSecrets}
							aria-describedby="{uid}-secrets-hint"
						/>
						<span class="font-medium">{m.lb_secrets_label()}</span>
					</label>
					<span id="{uid}-secrets-hint" class="bb-subtle text-xs">{m.lb_secrets_hint()}</span>
					{#if form.includeSecrets}
						<div class="alert alert-soft alert-warning py-2 text-[0.8125rem]" role="alert">
							<Icon name="alert" class="size-4" /><span>{m.lb_secrets_warn()}</span>
						</div>
					{/if}
				</div>

				<div
					role="radiogroup"
					aria-labelledby="{uid}-cap-title"
					class="flex flex-col gap-2 border-t border-base-300 pt-3"
				>
					<span id="{uid}-cap-title" class="text-sm font-medium">{m.pw_cap_title()}</span>
					{#each captchaOptions as opt (opt.value)}
						<label
							class="flex cursor-pointer items-center gap-2 text-sm"
							for="{uid}-cap-{opt.value}"
						>
							<input
								id="{uid}-cap-{opt.value}"
								type="radio"
								class="radio radio-sm"
								name="{uid}-captcha"
								value={opt.value}
								bind:group={form.captcha}
							/>
							<span>{opt.label()}</span>
						</label>
					{/each}
					{#if form.captcha === 'pow'}
						<p class="text-[0.8125rem] bb-muted">{m.pw_pow_desc()}</p>
					{:else if form.captcha === 'none'}
						<p class="text-[0.8125rem] bb-muted">{m.pw_none_desc()}</p>
					{:else}
						<div class="flex flex-col gap-3">
							<p class="text-[0.8125rem] bb-muted">
								{m.lb_ts_desc()}
								<a
									class="link link-primary"
									href="https://developers.cloudflare.com/turnstile/"
									target="_blank"
									rel="noopener noreferrer">{m.lb_ts_link()}</a
								>
							</p>
							<div class="grid gap-x-4 gap-y-3 sm:grid-cols-2">
								<label class="flex flex-col gap-1 text-sm" for="{uid}-tssite">
									<span class="bb-muted">{m.lb_ts_site()}</span>
									<input
										id="{uid}-tssite"
										type="text"
										class="input input-sm w-full font-mono"
										bind:value={form.tsSiteKey}
										autocomplete="off"
										spellcheck="false"
										aria-invalid={errors.turnstile ? 'true' : undefined}
									/>
								</label>
								<label class="flex flex-col gap-1 text-sm" for="{uid}-tssecret">
									<span class="bb-muted">{m.lb_ts_secret()}</span>
									<input
										id="{uid}-tssecret"
										type="password"
										class="input input-sm w-full font-mono"
										bind:value={form.tsSecretKey}
										autocomplete="off"
										aria-invalid={errors.turnstile ? 'true' : undefined}
									/>
								</label>
							</div>
							{#if errors.turnstile}<p class="text-error text-xs" role="alert">
									{m.lb_ts_both()}
								</p>{/if}
						</div>
					{/if}
				</div>

				{#if submitError}<p class="text-error text-[0.8125rem] wrap-anywhere" role="alert">
						{submitError}
					</p>{/if}

				<div class="flex justify-end gap-2 border-t border-base-300 pt-3">
					<button type="button" class="btn btn-sm btn-ghost" onclick={requestClose}
						>{m.cancel()}</button
					>
					<button type="submit" class="btn btn-sm btn-primary" disabled={phase === 'starting'}>
						{#if phase === 'starting'}<span
								class="loading loading-spinner loading-xs"
								aria-hidden="true"
							></span>{/if}
						{m.lb_export_start()}
					</button>
				</div>
			</form>
		{/if}
	</div>
</Modal>
