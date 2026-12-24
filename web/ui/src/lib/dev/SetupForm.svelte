<script lang="ts">
	import { onMount, tick } from 'svelte';
	import Icon from '../Icon.svelte';
	import { EmptyState, Tip } from '../ui';
	import { getApi, postApi, type ApiResult } from '../netio';
	import * as m from '../paraglide/messages.js';
	import {
		isSecret,
		secretDisplay,
		failureKind,
		setupChanges,
		sharedDraft,
		type SetupChanges,
		type SetupConfig,
		type SetupErrors,
		type SetupField,
		type SetupGroup,
		type SetupValue
	} from './setup';

	const groups: { key: SetupGroup; label: () => string }[] = [
		{ key: 'database', label: m.setup_database },
		{ key: 'market', label: m.market },
		{ key: 'account', label: m.account },
		{ key: 'backtest', label: m.backtest },
		{ key: 'starter', label: m.setup_first_strategy },
		{ key: 'display', label: m.setup_display }
	];
	const labels: Record<string, () => string> = {
		'database.url': m.setup_database_url,
		'database.db_type': m.setup_database_type,
		'database.max_pool_size': m.setup_pool_size,
		'database.auto_create': m.setup_auto_create,
		'market.label': m.market,
		'market.venue': m.exchange,
		'market.type': m.setup_market_type,
		'account.name': m.setup_account_name,
		'account.venue': m.exchange,
		'account.no_trade': m.setup_no_trade,
		'account.api_key': m.setup_api_key,
		'account.api_secret': m.setup_api_secret,
		display_timezone: m.timezone,
		stake_amount: m.setup_stake_amount,
		base_currency: m.setup_stake_currency,
		'starter.strategy': m.strategy,
		'starter.pair': m.setup_first_pair,
		'starter.timeframe': m.setup_first_timeframe,
		'starter.balance': m.setup_first_balance,
		time_start: m.setup_time_start,
		time_end: m.setup_time_end,
		bt_strict: m.setup_bt_strict,
		bt_no_kline_download: m.setup_bt_no_kline_download
	};

	let config = $state<SetupConfig>();
	let draft = $state<SetupChanges>({});
	let replacing = $state<Record<string, boolean>>({});
	let errors = $state<SetupErrors>({});
	let form = $state<HTMLFormElement>();
	let account = $state('');
	let accountInput = $state('');
	let newAccount = $state(false);
	let busy = $state(true);
	let status = $state('');
	let failed = $state(false);
	// venue the selected account holds credentials for
	let exchangeChanged = $derived(
		Object.hasOwn(draft, 'account.venue') &&
			draft['account.venue'] !== config?.fields.find(({ key }) => key === 'account.venue')?.value
	);
	let exchange = $derived(
		display(
			draft['account.venue'] ?? config?.fields.find(({ key }) => key === 'account.venue')?.value
		)
	);

	// 仅用于保存栏提示：与提交时相同的差异计算，不含密码输入框里的内容
	let dirty = $derived(
		!!config &&
			(Object.keys(replacing).length > 0 ||
				Object.keys(setupChanges(config.fields, draft, {}, account, newAccount).changes).length > 0)
	);

	onMount(() => {
		void load().then(async () => {
			// 支持 /setting#setup-group-starter 这类深链：配置载入后滚动到对应分区
			const anchor = window.location.hash.slice(1);
			if (!anchor.startsWith('setup-group-')) return;
			await tick();
			document.getElementById(anchor)?.scrollIntoView({ block: 'start' });
		});
	});

	function setStatus(text: string, error = false) {
		status = text;
		failed = error;
	}

	function selectedAccount(data: SetupConfig): string {
		const name = data.fields.find(({ key }) => key === 'account.name')?.value;
		return typeof name === 'string' ? name : '';
	}

	function snapshot(response: ApiResult): SetupConfig | undefined {
		if (
			response.code !== 200 ||
			response.msg ||
			response.fields_errors ||
			!Array.isArray(response.fields) ||
			typeof response.digest !== 'string'
		)
			return;
		const fields = (response.fields as SetupField[]).filter(({ key }) =>
			Object.hasOwn(labels, key)
		);
		return {
			digest: response.digest,
			setup_only: response.setup_only === true,
			setup_reason: typeof response.setup_reason === 'string' ? response.setup_reason : undefined,
			fields: fields.map((field) =>
				isSecret(field)
					? {
							...field,
							options: undefined,
							value: secretDisplay(field.value),
							running: secretDisplay(field.running)
						}
					: field
			)
		};
	}

	async function load(nextAccount?: string, preserveShared = false) {
		busy = true;
		// switching accounts keeps the replacements typed for shared fields (the database URL)
		clearPasswords(preserveShared);
		errors = {};
		setStatus('');
		try {
			const response = await getApi(
				'/dev/setup/config',
				nextAccount ? { account: nextAccount } : undefined
			);
			const data = snapshot(response);
			if (!data || (nextAccount && selectedAccount(data) !== nextAccount)) {
				handleError(response, m.setup_load_failed());
				return;
			}
			const shared = preserveShared && config ? sharedDraft(config.fields, draft) : {};
			newAccount =
				nextAccount !== undefined &&
				!data.fields.find(({ key }) => key === 'account.name')?.options?.includes(nextAccount);
			config = data;
			draft = shared;
			account = nextAccount ?? selectedAccount(data);
			accountInput = account;
		} finally {
			busy = false;
		}
	}

	function password(key: string) {
		const input = form?.elements.namedItem(key);
		return input instanceof HTMLInputElement && input.type === 'password' ? input : undefined;
	}

	function clearPasswords(accountOnly = false) {
		for (const key of Object.keys(replacing)) {
			if (accountOnly && !key.startsWith('account.')) continue;
			const input = password(key);
			if (input) input.value = '';
			delete replacing[key];
		}
	}

	function update(key: string, value: SetupValue) {
		if (key === 'account.venue' && value !== draft[key]) clearPasswords(true);
		draft[key] = value;
		delete errors[key];
		setStatus('');
	}

	function handleError(response: ApiResult, fallback: string) {
		const remoteErrors = response.fields_errors as SetupErrors | undefined;
		errors = Object.fromEntries(
			Object.entries(remoteErrors ?? {}).filter(([key]) => Object.hasOwn(labels, key))
		);
		const kind = failureKind(response.code, errors);
		setStatus(
			kind === 'conflict'
				? m.setup_conflict()
				: kind === 'invalid_fields'
					? m.setup_review_fields()
					: [fallback, remoteErrors?.reason].filter(Boolean).join(' '),
			true
		);
	}

	async function submit(target?: 'database' | 'market') {
		if (!config || busy || (target !== 'database' && accountInput.trim() !== account)) return;
		const replacements: Record<string, string> = {};
		for (const field of config.fields) {
			if (!replacing[field.key]) continue;
			const input = password(field.key);
			if (input?.value) replacements[field.key] = input.value;
		}
		const { changes, errors: invalid } = setupChanges(
			config.fields,
			draft,
			replacements,
			account,
			newAccount,
			target
		);
		errors = invalid;
		if (Object.keys(errors).length) {
			setStatus(m.setup_review_fields(), true);
			return;
		}
		if (!target && !Object.keys(changes).length) {
			setStatus(m.setup_no_changes());
			return;
		}
		busy = true;
		setStatus('');
		try {
			const response = await postApi(target ? '/dev/setup/test' : '/dev/setup/config', {
				digest: config.digest,
				changes,
				...(target ? { target } : {})
			});
			if (target) {
				if (response.code === 200 && response.ok === true) setStatus(m.setup_connection_ok());
				else handleError(response, m.setup_test_failed());
				return;
			}
			const data = snapshot(response);
			if (data) {
				draft = {};
				clearPasswords();
				newAccount = false;
				if (account && selectedAccount(data) !== account) {
					config = undefined;
					await load(account);
					if (config) setStatus(m.save_success());
					return;
				}
				config = data;
				account = selectedAccount(data);
				accountInput = account;
				setStatus(m.save_success());
			} else {
				handleError(response, m.setup_save_failed());
			}
		} finally {
			busy = false;
		}
	}

	function errorText(code: string) {
		switch (code) {
			case 'required':
				return m.setup_required();
			case 'connection_failed':
				return m.setup_test_failed();
			case 'unsupported':
				return m.setup_unsupported();
			case 'conflict':
				return m.setup_conflict();
			default:
				return m.setup_invalid();
		}
	}

	function hasDiff(field: SetupField) {
		return field.running !== undefined && field.running !== field.value;
	}

	function metaTitle(field: SetupField) {
		const parts = [field.effect === 'restart' ? m.setup_restart() : m.setup_next_run()];
		if (field.source) parts.push(m.setup_source({ source: field.source }));
		if (field.value !== undefined) parts.push(m.setup_saved({ value: display(field.value) }));
		if (field.running !== undefined) parts.push(m.setup_running({ value: display(field.running) }));
		return parts.join(' · ');
	}

	function display(value?: SetupValue) {
		if (typeof value === 'boolean') return value ? m.yes() : m.no();
		return value === undefined || value === '' ? m.setup_unset() : String(value);
	}
</script>

{#snippet accountSelector(field: SetupField)}
	<div class="flex flex-wrap gap-2">
		<input
			id="setup-{field.key}"
			class="input input-sm min-w-0 flex-1"
			type="text"
			bind:value={accountInput}
			list={field.options?.length ? 'setup-accounts' : undefined}
			autocomplete="off"
			spellcheck={false}
			aria-invalid={!!errors[field.key]}
			aria-describedby="setup-meta-{field.key}"
		/>
		{#if field.options?.length}
			<datalist id="setup-accounts">
				{#each field.options as option, _i (_i)}<option value={String(option)}></option>{/each}
			</datalist>
		{/if}
		<button
			type="button"
			class="btn btn-sm"
			disabled={!accountInput.trim() ||
				(accountInput.trim() === account && (newAccount || field.options?.includes(account)))}
			onclick={() => load(accountInput.trim(), true)}>{m.setup_select_account()}</button
		>
	</div>
	<p class="flex items-center gap-1 text-xs bb-muted">
		{m.setup_selected_account({ account: display(account) })}
		<Tip text={m.setup_account_help()} />
	</p>
{/snippet}

{#snippet control(field: SetupField)}
	{@const id = 'setup-' + field.key}
	{@const value = draft[field.key] ?? field.value}
	{@const meta = 'setup-meta-' + field.key}
	{#if field.key === 'account.name'}
		{@render accountSelector(field)}
	{:else if isSecret(field)}
		{@const exchangeCredential = field.key.startsWith('account.')}
		{#if replacing[field.key]}
			<div class="flex flex-wrap gap-2">
				<input
					{id}
					name={field.key}
					type="password"
					class="input input-sm min-w-0 flex-1"
					autocomplete="new-password"
					spellcheck={false}
					aria-describedby={meta}
					aria-invalid={!!errors[field.key]}
					oninput={() => {
						delete errors[field.key];
						setStatus('');
					}}
				/>
				<button
					type="button"
					class="btn btn-sm"
					onclick={() => {
						const input = password(field.key);
						if (input) input.value = '';
						delete replacing[field.key];
						delete errors[field.key];
						setStatus('');
					}}>{m.cancel()}</button
				>
			</div>
		{:else}
			<button
				{id}
				type="button"
				class="btn btn-sm self-start"
				aria-describedby={meta}
				disabled={exchangeCredential && (!account || accountInput.trim() !== account)}
				onclick={() => {
					replacing[field.key] = true;
				}}>{m.setup_replace()}</button
			>
		{/if}
		{#if replacing[field.key]}
			<p class="text-xs bb-muted">
				{#if exchangeCredential}{m.setup_credential_help({
						exchange
					})}{:else}{m.setup_secret_help()}{/if}
			</p>
		{/if}
	{:else if field.kind === 'select'}
		{@const selectedIndex = (field.options ?? []).findIndex((option) => option === value)}
		<select
			{id}
			class="select select-sm w-full"
			value={selectedIndex < 0 ? '' : String(selectedIndex)}
			aria-describedby={meta}
			aria-invalid={!!errors[field.key]}
			onchange={(event) =>
				update(
					field.key,
					event.currentTarget.value === ''
						? ''
						: (field.options ?? [])[Number(event.currentTarget.value)]
				)}
		>
			{#if !(field.options ?? []).includes(value as SetupValue)}
				<option value="">{display(value)}</option>
			{/if}
			{#each field.options ?? [] as option, index (index)}
				<option value={String(index)}>{display(option)}</option>
			{/each}
		</select>
	{:else if field.kind === 'boolean'}
		<input
			{id}
			type="checkbox"
			class="toggle toggle-sm toggle-primary"
			aria-describedby={meta}
			aria-invalid={!!errors[field.key]}
			checked={value === true ||
				(value === undefined && field.key === 'account.no_trade' && newAccount)}
			onchange={(event) => update(field.key, event.currentTarget.checked)}
		/>
	{:else}
		<input
			{id}
			type={field.kind === 'number' ? 'number' : 'text'}
			step={field.kind === 'number' ? 'any' : undefined}
			placeholder={field.key === 'time_start' || field.key === 'time_end' ? 'YYYYMMDD' : undefined}
			class="input input-sm w-full"
			value={String(value ?? '')}
			autocomplete="off"
			spellcheck={false}
			aria-describedby={meta}
			aria-invalid={!!errors[field.key]}
			oninput={(event) => update(field.key, event.currentTarget.value)}
		/>
	{/if}
{/snippet}

{#if config?.setup_only}
	<p class="alert alert-warning alert-soft text-sm">
		<Icon name="alert" class="size-4" />
		<span>
			{m.setup_only_mode()}
			{#if config.setup_reason}<span class="block break-words font-medium"
					>{config.setup_reason}</span
				>{/if}
		</span>
	</p>
{/if}
{#if config}
	<form
		bind:this={form}
		autocomplete="off"
		novalidate
		onsubmit={(event) => {
			event.preventDefault();
			void submit();
		}}
	>
		<fieldset disabled={busy} class="grid min-w-0 items-start gap-4 2xl:grid-cols-2">
			{#each groups as group (group.key)}
				{@const fields = config.fields.filter((field) => field.group === group.key)}
				{#if fields.length}
					<section class="bb-panel scroll-mt-16" aria-labelledby="setup-group-{group.key}">
						<div class="bb-panel-head">
							<h2 id="setup-group-{group.key}" class="bb-panel-title scroll-mt-16">
								{group.label()}
							</h2>
							{#if group.key === 'database'}
								<button type="button" class="btn btn-sm" onclick={() => submit('database')}
									>{m.setup_test_database()}</button
								>
							{:else if group.key === 'account'}
								<button
									type="button"
									class="btn btn-sm"
									disabled={accountInput.trim() !== account}
									onclick={() => submit('market')}>{m.setup_test_exchange()}</button
								>
							{/if}
						</div>
						<div class="bb-panel-body grid gap-x-6 gap-y-4 sm:grid-cols-2">
							{#each fields as field (field.key)}
								{@const hidePrevious =
									exchangeChanged && isSecret(field) && field.key.startsWith('account.')}
								<div
									class="flex min-w-0 flex-col gap-1 text-sm"
									class:sm:col-span-2={field.key === 'database.url' || field.key === 'account.name'}
								>
									<label class="bb-muted" for="setup-{field.key}" title={metaTitle(field)}
										>{labels[field.key]()}</label
									>
									{@render control(field)}
									<div
										id="setup-meta-{field.key}"
										class="flex flex-wrap gap-x-3 gap-y-0.5 break-all text-xs bb-subtle"
									>
										{#if errors[field.key]}<span class="basis-full text-error"
												>{errorText(errors[field.key])}</span
											>{/if}
										{#if field.key === 'time_start' && config.setup_only}
											<span class="basis-full">{m.setup_time_start_help()}</span>
										{/if}
										{#if field.effect === 'restart'}
											<span class="badge badge-warning badge-soft badge-xs"
												>{m.setup_restart()}</span
											>
										{/if}
										{#if hasDiff(field) && !hidePrevious}
											{#if field.source}<span>{m.setup_source({ source: field.source })}</span>{/if}
											{#if field.value !== undefined}<span
													>{m.setup_saved({ value: display(field.value) })}</span
												>{/if}
											<span>{m.setup_running({ value: display(field.running) })}</span>
										{/if}
									</div>
								</div>
							{/each}
						</div>
					</section>
				{/if}
			{/each}
		</fieldset>
		<!-- 保存栏固定在视口底部，长表单滚动时始终可见 -->
		<div class="setup-savebar">
			<p
				class="mr-auto min-w-0 text-[0.8125rem]"
				class:text-error={failed}
				class:bb-muted={!failed}
				role="status"
			>
				{#if busy}
					<span class="inline-flex items-center gap-2"
						><span class="loading loading-spinner loading-xs" aria-hidden="true"
						></span>{m.loading()}</span
					>
				{:else if status}
					{status}
				{:else if dirty}
					{m.dev_set_unsaved()}
				{/if}
			</p>
			<button
				class="btn btn-sm btn-ghost"
				type="button"
				disabled={busy}
				onclick={() => load(account || undefined)}>{m.setup_reload()}</button
			>
			<button
				class="btn btn-sm btn-primary"
				type="submit"
				disabled={busy || accountInput.trim() !== account}>{m.save()}</button
			>
		</div>
	</form>
{:else if busy}
	<div class="bb-panel" role="status" aria-label={m.loading()}>
		<div class="bb-panel-head"><span class="skeleton h-4 w-24"></span></div>
		<div class="bb-panel-body grid gap-x-6 gap-y-4 sm:grid-cols-2">
			{#each [...Array(4).keys()] as _i (_i)}
				<div class="flex flex-col gap-2">
					<span class="skeleton h-3 w-24"></span><span class="skeleton h-8 w-full"></span>
				</div>
			{/each}
		</div>
	</div>
{:else}
	<div class="bb-panel">
		<EmptyState
			tone="error"
			icon="alert"
			title={status || m.setup_load_failed()}
			description={m.dev_set_load_failed_desc()}
		>
			<button class="btn btn-sm" type="button" onclick={() => load()}>{m.setup_reload()}</button>
		</EmptyState>
	</div>
{/if}

<style>
	.setup-savebar {
		position: sticky;
		bottom: 0;
		z-index: 5;
		display: flex;
		flex-wrap: wrap;
		align-items: center;
		gap: 0.5rem;
		margin-top: 1rem;
		padding-block: 0.625rem;
		border-top: 1px solid var(--color-base-300);
		background: var(--color-base-100);
		padding-inline: 0.75rem;
		margin-inline: -0.75rem;
		box-shadow: 0 -6px 12px -8px rgb(0 0 0 / 0.15);
	}
</style>
