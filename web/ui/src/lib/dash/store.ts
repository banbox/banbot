import { get, writable } from 'svelte/store';
import { persisted } from 'svelte-persisted-store';
import type { BotTicket, BotAccount } from './types';
import { DashCtx, DashSave } from './context';
import { getAccApi } from '$lib/netio';
import { site } from '$lib/stores/site';
import { migrateTickets, sameTicket } from './connect';

// 创建全局状态stores
export const ctx = writable<DashCtx>(new DashCtx());
export const save = persisted('dash', new DashSave());

// 旧版本把明文密码存进了 localStorage：读到旧结构时照常可用，立刻写回一份去掉密码的数据。
// 密码只在登录对话框的内存里使用一次，之后只保留地址、用户名和 token。
if (typeof localStorage !== 'undefined') {
	const legacy = migrateTickets(get(save).tickets ?? []);
	if (legacy.changed) {
		save.update((s) => {
			s.tickets = legacy.tickets as BotTicket[];
			return s;
		});
	}
}

/** 保存登录成功得到的凭证：同一地址同一用户则更新 token 与账户，否则新增。不保存密码。 */
export function saveTicket(info: BotTicket) {
	const clean: BotTicket = { ...info, needs_login: false };
	delete clean.password;
	save.update((s) => {
		const idx = s.tickets.findIndex((t) => sameTicket(t, clean));
		if (idx >= 0) s.tickets[idx] = clean;
		else s.tickets.push(clean);
		return s;
	});
	// 旧 token 对应的账户从内存里移除，由 loadBotAccounts 按新 token 重建
	ctx.update((c) => {
		c.accounts = c.accounts.filter((a) => a.url !== clean.url);
		return c;
	});
	if (get(acc).url === clean.url) {
		acc.update((a) => ({ ...a, token: clean.token || '' }));
	}
}

/** 移除一条凭证及其内存中的账户。 */
export function removeTicket(ticket: { url: string; user_name: string }) {
	save.update((s) => {
		s.tickets = s.tickets.filter((t) => !sameTicket(t, ticket));
		if (s.current.startsWith(ticket.url + '_')) s.current = '';
		return s;
	});
	ctx.update((c) => {
		c.accounts = c.accounts.filter((a) => a.url !== ticket.url);
		return c;
	});
}
export const acc = writable<BotAccount>({
	id: '',
	url: '',
	name: '',
	account: '',
	role: '',
	token: ''
});

export function activeAcc(accInfo: BotAccount) {
	acc.set(accInfo);
	save.update((s) => {
		s.current = accInfo.id;
		return s;
	});
}

// 更新账户信息
export async function updateAcc(accInfo: BotAccount) {
	site.update((s) => {
		s.apiHost = accInfo.url;
		s.apiReady = true;
		return s;
	});
	acc.set(accInfo);
	const rsp = await getAccApi('/today_num');
	if (rsp.code === 200) {
		accInfo.status = rsp.running ? 'running' : 'stopped';
		accInfo.dayDoneNum = rsp.dayDoneNum;
		accInfo.dayDonePft = rsp.dayDonePft;
		accInfo.dayOpenNum = rsp.dayOpenNum;
		accInfo.dayOpenPft = rsp.dayOpenPft;
		accInfo.fxUnavailable = rsp.fxUnavailable;
	} else if (rsp.code === 401) {
		accInfo.role = 'del';
	} else if (rsp.code === 403) {
		// The login grants the account but the server does not serve it (yet): in a multi-account run the account
		// robots attach one after another. Mark it and go on with the bot's other accounts.
		accInfo.status = 'starting';
	} else if (rsp.msg && rsp.msg.indexOf('FetchError') >= 0) {
		accInfo.status = 'disconnected';
	} else {
		console.error('update acc status fail', acc, rsp);
	}
}

// 加载机器人账户信息
export async function loadBotAccounts(bot: BotTicket, request: boolean = false): Promise<boolean> {
	if (!bot.accounts) return false;
	// 需要重新登录的机器人不再把过期 token 放进可用账户，等用户重新登录
	if (bot.needs_login && !request) return false;
	const accounts = get(ctx).accounts;
	let hasValid = false;
	let authFailed = false;

	let allowApi = true;
	for (const account of Object.keys(bot.accounts).sort()) {
		if (!Object.prototype.hasOwnProperty.call(bot.accounts, account)) {
			continue;
		}
		const role = bot.accounts[account];
		const accInfo: BotAccount = {
			id: `${bot.url}_${account}`,
			url: bot.url,
			name: bot.name || '',
			account: account,
			role: role,
			token: bot.token || '',
			env: bot.env || '',
			market: bot.market || ''
		};
		if (request) {
			if (allowApi) {
				await updateAcc(accInfo);
				if (accInfo.role === 'del') {
					authFailed = true;
					continue;
				}
				if (accInfo.status === 'disconnected') {
					allowApi = false;
				}
			} else {
				accInfo.status = 'disconnected';
			}
		}

		const existingIdx = accounts.findIndex((a) => a.url === bot.url && a.account === account);
		hasValid = true;

		if (existingIdx >= 0) {
			// 如果新角色是admin且旧角色不是admin，则更新
			const old = accounts[existingIdx];
			if (role === 'admin' && old.role !== 'admin') {
				old.role = 'admin';
				old.token = bot.token || old.token;
			}
		} else {
			// 新账户直接添加
			accounts.push(accInfo);
		}
	}
	ctx.update((c) => {
		c.accounts = accounts;
		return c;
	});
	if (request) {
		// token 失效不再丢弃凭证：保留地址与用户名，标记为需要重新登录，由用户在列表页重新登录
		bot.needs_login = !hasValid && authFailed;
	}
	if (!hasValid && !authFailed) {
		bot.name = 'del';
	}
	return hasValid;
}

export async function loadAccounts(request: boolean = false) {
	const saveShot = get(save);
	const tickets = saveShot.tickets;
	await Promise.all(tickets.map(async (bot) => await loadBotAccounts(bot, request)));
	const validTickets = tickets.filter((t) => t.name !== 'del');
	if (validTickets.length < tickets.length) {
		save.update((s) => {
			s.tickets = validTickets;
			s.current = '';
			return s;
		});
	} else if (request) {
		// 持久化 needs_login 标记
		save.update((s) => s);
	}
	const accounts = get(ctx).accounts;
	const selected = accounts.filter((a) => a.id === saveShot.current);
	if (selected.length > 0) {
		acc.set(selected[0]);
	} else if (accounts.length > 0) {
		activeAcc(accounts[0]);
	} else {
		//console.log('no accounts avaiable', saveShot);
	}
}
