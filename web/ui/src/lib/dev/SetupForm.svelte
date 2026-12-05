<script lang="ts">
	import { onMount } from 'svelte';
	import { getApi, postApi, type ApiResult } from '../netio';
	import * as m from '../paraglide/messages.js';
	import {
		isSecret, secretDisplay, setupChanges, sharedDraft,
		type SetupChanges, type SetupConfig, type SetupErrors, type SetupField, type SetupGroup, type SetupValue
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
		'exchange.name': m.exchange,
		market_type: m.setup_market_type,
		contract_type: m.setup_contract_type,
		'account.name': m.setup_account_name,
		'account.no_trade': m.setup_no_trade,
		'account.api_key': m.setup_api_key,
		'account.api_secret': m.setup_api_secret,
		display_timezone: m.timezone,
		stake_amount: m.setup_stake_amount,
		stake_currency: m.setup_stake_currency,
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
	let exchangeChanged = $derived(Object.hasOwn(draft, 'exchange.name') &&
		draft['exchange.name'] !== config?.fields.find(({ key }) => key === 'exchange.name')?.value);
	let exchange = $derived(display(draft['exchange.name'] ?? config?.fields.find(({ key }) =>
		key === 'exchange.name')?.value));

	onMount(() => { void load(); });

	function setStatus(text: string, error = false) {
		status = text;
		failed = error;
	}

	function selectedAccount(data: SetupConfig): string {
		const name = data.fields.find(({ key }) => key === 'account.name')?.value;
		return typeof name === 'string' ? name : '';
	}

	function snapshot(response: ApiResult): SetupConfig | undefined {
		if (response.code !== 200 || response.msg || response.fields_errors ||
			!Array.isArray(response.fields) || typeof response.digest !== 'string') return;
		const fields = (response.fields as SetupField[]).filter(({ key }) => Object.hasOwn(labels, key));
		return {
			digest: response.digest,
			setup_only: response.setup_only === true,
			fields: fields.map((field) => isSecret(field) ? {
				...field, options: undefined,
				value: secretDisplay(field.value), running: secretDisplay(field.running)
			} : field)
		};
	}

	async function load(nextAccount?: string, preserveShared = false) {
		busy = true;
		clearPasswords();
		errors = {};
		setStatus('');
		try {
			const response = await getApi('/dev/setup/config', nextAccount ? { account: nextAccount } : undefined);
			const data = snapshot(response);
			if (!data || (nextAccount && selectedAccount(data) !== nextAccount)) {
				handleError(response, m.setup_load_failed());
				return;
			}
			const shared = preserveShared && config ? sharedDraft(config.fields, draft) : {};
			newAccount = nextAccount !== undefined &&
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
		if (key === 'exchange.name' && value !== draft[key]) clearPasswords(true);
		draft[key] = value;
		delete errors[key];
		setStatus('');
	}

	function handleError(response: ApiResult, fallback: string) {
		const remoteErrors = response.fields_errors as SetupErrors | undefined;
		errors = Object.fromEntries(Object.entries(remoteErrors ?? {}).filter(([key]) => Object.hasOwn(labels, key)));
		const conflict = response.code === 409 || Object.values(errors).includes('conflict');
		setStatus(conflict ? m.setup_conflict() : fallback, true);
	}

	async function submit(target?: 'database' | 'exchange') {
		if (!config || busy || (target !== 'database' && accountInput.trim() !== account)) return;
		const replacements: Record<string, string> = {};
		for (const field of config.fields) {
			if (!replacing[field.key]) continue;
			const input = password(field.key);
			if (input?.value) replacements[field.key] = input.value;
		}
		const { changes, errors: invalid } = setupChanges(config.fields, draft, replacements, account, newAccount, target);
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
				digest: config.digest, changes, ...(target ? { target } : {})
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
			case 'required': return m.setup_required();
			case 'connection_failed': return m.setup_test_failed();
			case 'unsupported': return m.setup_unsupported();
			case 'conflict': return m.setup_conflict();
			default: return m.setup_invalid();
		}
	}

	function display(value?: SetupValue) {
		if (typeof value === 'boolean') return value ? m.yes() : m.no();
		return value === undefined || value === '' ? m.setup_unset() : String(value);
	}
</script>

{#snippet accountSelector(field: SetupField)}
	<div class="flex flex-wrap gap-2">
		<input id="setup-{field.key}" class="input min-w-0 flex-1" type="text" bind:value={accountInput}
			list={field.options?.length ? 'setup-accounts' : undefined}
			autocomplete="off" spellcheck={false} aria-invalid={!!errors[field.key]} aria-describedby="setup-meta-{field.key}" />
		{#if field.options?.length}
			<datalist id="setup-accounts">
				{#each field.options as option}<option value={String(option)}></option>{/each}
			</datalist>
		{/if}
		<button type="button" class="btn" disabled={!accountInput.trim() ||
			(accountInput.trim() === account && (newAccount || field.options?.includes(account)))}
			onclick={() => load(accountInput.trim(), true)}>{m.setup_select_account()}</button>
	</div>
	<p class="text-sm text-base-content/70">{m.setup_selected_account({ account: display(account) })}</p>
	<p class="text-sm text-base-content/70">{m.setup_account_help()}</p>
{/snippet}

{#snippet control(field: SetupField)}
	{@const id = 'setup-' + field.key}
	{@const value = draft[field.key] ?? field.value}
	{@const meta = 'setup-meta-' + field.key}
	{#if field.key === 'account.name'}
		{@render accountSelector(field)}
	{:else if isSecret(field)}
		{@const exchangeCredential = field.key.startsWith('account.')}
		<p class="text-sm text-base-content/70">
			{#if exchangeCredential}{m.setup_credential_help({ exchange })}{:else}{m.setup_secret_help()}{/if}
		</p>
		{#if replacing[field.key]}
			<div class="flex flex-wrap gap-2">
				<input {id} name={field.key} type="password" class="input min-w-0 flex-1" autocomplete="new-password"
					spellcheck={false} aria-describedby={meta} aria-invalid={!!errors[field.key]}
					oninput={() => { delete errors[field.key]; setStatus(''); }} />
				<button type="button" class="btn" onclick={() => {
					const input = password(field.key);
					if (input) input.value = '';
					delete replacing[field.key];
					delete errors[field.key];
					setStatus('');
				}}>{m.cancel()}</button>
			</div>
		{:else}
			<button {id} type="button" class="btn btn-outline btn-sm self-start" aria-describedby={meta}
				disabled={exchangeCredential && (!account || accountInput.trim() !== account)}
				onclick={() => { replacing[field.key] = true; }}>{m.setup_replace()}</button>
		{/if}
	{:else if field.kind === 'select'}
		{@const selectedIndex = (field.options ?? []).findIndex((option) => option === value)}
		<select {id} class="select w-full" value={selectedIndex < 0 ? '' : String(selectedIndex)}
			aria-describedby={meta} aria-invalid={!!errors[field.key]}
			onchange={(event) => update(field.key, event.currentTarget.value === '' ?
				'' : (field.options ?? [])[Number(event.currentTarget.value)])}>
			{#if !(field.options ?? []).includes(value as SetupValue)}
				<option value="">{display(value)}</option>
			{/if}
			{#each field.options ?? [] as option, index}
				<option value={String(index)}>{display(option)}</option>
			{/each}
		</select>
	{:else if field.kind === 'boolean'}
		<input {id} type="checkbox" class="checkbox checkbox-primary" aria-describedby={meta}
			aria-invalid={!!errors[field.key]} checked={value === true || (value === undefined && field.key === 'account.no_trade' && newAccount)}
			onchange={(event) => update(field.key, event.currentTarget.checked)} />
	{:else}
		<input {id} type={field.kind === 'number' ? 'number' : 'text'} step={field.kind === 'number' ? 'any' : undefined}
			placeholder={field.key === 'time_start' || field.key === 'time_end' ? 'YYYYMMDD' : undefined}
			class="input w-full" value={String(value ?? '')} autocomplete="off" spellcheck={false}
			aria-describedby={meta} aria-invalid={!!errors[field.key]}
			oninput={(event) => update(field.key, event.currentTarget.value)} />
	{/if}
{/snippet}

{#if config?.setup_only}
	<p class="alert alert-warning mb-4">{m.setup_only_mode()}</p>
{/if}
{#if config}
	<form bind:this={form} autocomplete="off" novalidate onsubmit={(event) => { event.preventDefault(); void submit(); }}>
		<fieldset disabled={busy} class="min-w-0">
			{#each groups as group (group.key)}
				{@const fields = config.fields.filter((field) => field.group === group.key)}
				{#if fields.length}
					<section class="border-b border-base-300 pb-5 pt-4" aria-labelledby="setup-group-{group.key}">
						<div class="mb-3 flex flex-wrap items-center justify-between gap-2">
							<h2 id="setup-group-{group.key}" class="text-lg font-semibold">{group.label()}</h2>
							{#if group.key === 'database'}
								<button type="button" class="btn btn-sm" onclick={() => submit('database')}>{m.setup_test_database()}</button>
							{/if}
						</div>
						<div class="grid gap-x-6 gap-y-4 lg:grid-cols-2">
							{#each fields as field (field.key)}
								{@const hidePrevious = exchangeChanged && isSecret(field) && field.key.startsWith('account.')}
								<div class="flex min-w-0 flex-col gap-1.5">
									<label class="font-medium" for="setup-{field.key}">{labels[field.key]()}</label>
									{@render control(field)}
									<div id="setup-meta-{field.key}" class="flex flex-wrap gap-x-3 gap-y-1 break-all text-xs text-base-content/70">
										{#if field.key === 'time_start' && config.setup_only}
											<span class="basis-full">{m.setup_time_start_help()}</span>
										{/if}
										<span>{field.effect === 'restart' ? m.setup_restart() : m.setup_next_run()}</span>
										{#if field.source && !hidePrevious}<span>{m.setup_source({ source: field.source })}</span>{/if}
										{#if field.value !== undefined && !hidePrevious}<span>{m.setup_saved({ value: display(field.value) })}</span>{/if}
										{#if field.running !== undefined && !hidePrevious}<span>{m.setup_running({ value: display(field.running) })}</span>{/if}
										{#if errors[field.key]}<span class="basis-full text-sm text-error">{errorText(errors[field.key])}</span>{/if}
									</div>
								</div>
							{/each}
						</div>
						{#if group.key === 'account'}
							<button type="button" class="btn btn-sm mt-4" disabled={accountInput.trim() !== account}
								onclick={() => submit('exchange')}>{m.setup_test_exchange()}</button>
						{/if}
					</section>
				{/if}
			{/each}
			<div class="mt-4 flex flex-wrap gap-2">
				<button class="btn btn-primary" type="submit" disabled={accountInput.trim() !== account}>{m.save()}</button>
				<button class="btn btn-ghost" type="button" onclick={() => load(account || undefined)}>{m.setup_reload()}</button>
			</div>
		</fieldset>
	</form>
{:else if !busy}
	<button class="btn" type="button" onclick={() => load()}>{m.setup_reload()}</button>
{/if}
<p class="mt-3 text-sm" class:text-error={failed} role="status">{busy ? m.loading() : status}</p>
