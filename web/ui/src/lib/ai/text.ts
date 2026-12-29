import * as m from '$lib/paraglide/messages.js';
import type { ClientId, ConnectErrorKind, Level, TokenStatus } from './connect';
import { CLIENT_NAMES } from './connect';

export const levelLabel = (level: string): string =>
	level === 'trade'
		? m.ai_level_trade()
		: level === 'operate'
			? m.ai_level_operate()
			: m.ai_level_read();
export const levelDesc = (level: Level, live = false): string =>
	level === 'trade'
		? m.ai_level_trade_desc()
		: level === 'operate'
			? live
				? m.ux7_level_operate_live()
				: m.ai_level_operate_desc()
			: m.ai_level_read_desc();
export const clientLabel = (id: ClientId): string =>
	id === 'generic' ? m.ai_client_other() : CLIENT_NAMES[id];
export const statusLabel = (s: TokenStatus): string =>
	s === 'revoked'
		? m.ai_status_revoked()
		: s === 'expired'
			? m.ai_status_expired()
			: m.ai_status_active();

export function errorText(kind: ConnectErrorKind, live: boolean): string {
	switch (kind) {
		case 'forbidden':
			return m.ai_err_forbidden();
		case 'password':
			return m.ai_err_password();
		case 'auth':
			return m.ai_err_auth();
		case 'rate':
			return m.ai_err_rate();
		case 'off':
			return live ? m.ai_err_off_live() : m.ai_err_off_dev();
		case 'unavailable':
			return m.ai_err_unavailable();
		case 'bad_request':
			return m.ai_err_bad_request();
		default:
			return m.ai_err_generic();
	}
}
