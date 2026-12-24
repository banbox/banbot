export type SetupValue = string | number | boolean;
export type SetupGroup = 'database' | 'market' | 'account' | 'backtest' | 'starter' | 'display';
export type SetupField = {
	key: string;
	kind: 'text' | 'secret' | 'select' | 'number' | 'boolean';
	group: SetupGroup;
	options?: SetupValue[];
	effect: 'restart' | 'next_run';
	value?: SetupValue;
	source?: string;
	running?: SetupValue;
};
export type SetupConfig = {
	fields: SetupField[];
	digest: string;
	setup_only?: boolean;
	setup_reason?: string;
};
export type SetupChanges = Record<string, SetupValue>;
export type SetupErrors = Record<string, string>;

export const secretMask = '••••••••';

export function isSecret(field: SetupField): boolean {
	return (
		field.kind === 'secret' ||
		['database.url', 'account.api_key', 'account.api_secret'].includes(field.key)
	);
}

export function secretDisplay(value: SetupField['value']): string {
	if (typeof value !== 'string' || !value) return '';
	return /^\$(?:[A-Za-z_]\w*|\{[A-Za-z_]\w*\})$/.test(value) ? value : secretMask;
}

export function isAccountField(key: string): boolean {
	return key.startsWith('account.');
}

export function sharedDraft(fields: SetupField[], draft: SetupChanges): SetupChanges {
	return Object.fromEntries(
		fields
			.filter((field) => !isAccountField(field.key) && !isSecret(field))
			.filter((field) => Object.hasOwn(draft, field.key) && draft[field.key] !== field.value)
			.map((field) => [field.key, draft[field.key]])
	);
}

export function setupChanges(
	fields: SetupField[],
	draft: SetupChanges,
	replacements: Record<string, string>,
	account: string,
	newAccount: boolean,
	target?: 'database' | 'market'
): { changes: SetupChanges; errors: SetupErrors } {
	const changes: SetupChanges = {};
	const errors: SetupErrors = {};
	for (const field of fields) {
		const { key, group, kind } = field;
		if (key === 'account.name') continue;
		if (target === 'database' && group !== 'database') continue;
		if (target === 'market' && group !== 'market' && group !== 'account') continue;
		if (isSecret(field)) {
			const replacement = replacements[key];
			if (replacement && replacement !== secretMask) changes[key] = replacement;
		} else if (Object.hasOwn(draft, key) && draft[key] !== field.value) {
			const value = draft[key];
			if (kind === 'number') {
				if (value === '' || !Number.isFinite(Number(value))) {
					errors[key] = value === '' ? 'required' : 'invalid';
					continue;
				}
				if (Number(value) !== field.value) changes[key] = Number(value);
			} else {
				changes[key] = value;
			}
		}
	}
	if (target !== 'database' && newAccount && !Object.hasOwn(changes, 'account.no_trade')) {
		changes['account.no_trade'] = true;
	}
	// Market fields edit one entry of `markets`: name it by its label whenever one of them is sent.
	if (target === 'market' || Object.keys(changes).some((key) => key.startsWith('market.'))) {
		const label = draft['market.label'] ?? fields.find(({ key }) => key === 'market.label')?.value;
		if (typeof label === 'string' && label) changes['market.label'] = label;
	}
	if (target === 'market' || Object.keys(changes).some(isAccountField)) {
		if (account) changes['account.name'] = account;
		else if (Object.keys(changes).some(isAccountField)) errors['account.name'] = 'required';
	}
	return { changes, errors };
}

/** Why a test or save failed: a rejected input is reported as such, not as a failed connection. */
export function failureKind(
	code: unknown,
	errors: SetupErrors
): 'conflict' | 'invalid_fields' | 'other' {
	const values = Object.values(errors);
	if (code === 409 || values.includes('conflict')) return 'conflict';
	return values.some((value) => value !== 'connection_failed') ? 'invalid_fields' : 'other';
}
