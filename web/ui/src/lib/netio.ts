import { $fetch, type SearchParameters, FetchError } from 'ofetch';
import _ from 'lodash';
import { site } from './stores/site';
import { get } from 'svelte/store';
import { acc } from './dash/store';
import type { BotAccount } from './dash/types';
import { canResumeAccountRequest } from './dash/request-account';
import { parseSeriesJSON } from './series/values';
import { chartToken } from './kline/auth';

// eslint-disable-next-line @typescript-eslint/no-explicit-any -- untyped JSON / server payload boundary
export type ApiResult = Record<string, any> & {
	code: number;
	/** the refusal of a failed request; not a body key, so it cannot collide with a reply member */
	serverMessage?: string;
	msg?: string;
};

type ApiType = 'GET' | 'POST' | 'PUT' | 'HEAD' | 'DELETE' | 'OPTIONS';

const requestApi = async function (
	method: ApiType,
	url: string,
	query?: SearchParameters,
	// eslint-disable-next-line @typescript-eslint/no-explicit-any -- untyped JSON / server payload boundary
	body?: RequestInit['body'] | Record<string, any>,
	// eslint-disable-next-line @typescript-eslint/no-explicit-any -- untyped JSON / server payload boundary
	headers?: Record<string, any>
): Promise<ApiResult> {
	const setup = url.startsWith('/dev/setup/');
	try {
		if (url.startsWith('/')) {
			const siteShot = get(site);
			if (!siteShot.apiReady) {
				// api not ready, wait for it
				return new Promise((resolve) => {
					site.update((s) => {
						s.apiReadyCbs.push(() => {
							requestApi(method, url, query, body, headers).then(resolve);
						});
						return s;
					});
				});
			}
			if (url.startsWith('/kline/')) {
				const token = chartToken(siteShot.liveChart, siteShot.apiHost, get(acc));
				if (token) headers = { ...headers, 'X-Authorization': 'Bearer ' + token };
			}
			url = `${siteShot.apiHost.replace(/\/$/, '')}/api${url}`;
		}
		site.update((s) => {
			s.loading = true;
			return s;
		});
		const rsp = await $fetch(url, {
			method,
			body,
			query,
			headers,
			...(setup ? { cache: 'no-store', redirect: 'error', retry: 0 } : {}),
			...(url.endsWith('/kline/series') || url.endsWith('/dev/data_series_diagnostics')
				? { parseResponse: parseSeriesJSON }
				: {})
		});
		site.update((s) => {
			s.loading = false;
			return s;
		});
		if (!_.isObject(rsp)) {
			return { code: 200, data: rsp };
		}
		// eslint-disable-next-line @typescript-eslint/no-explicit-any -- untyped JSON / server payload boundary
		const data = rsp as Record<string, any>;
		return { code: 200, msg: '', ...data };
	} catch (e) {
		site.update((s) => {
			s.loading = false;
			return s;
		});
		const err = e as FetchError;
		if (setup) {
			// the shared error envelope carries the form fields at fault as details
			return { code: err.status ?? 400, fields_errors: err.data?.error?.details };
		}
		let msg = err.toString();
		if (typeof err.data === 'string') {
			msg = err.data;
		} else if (typeof err.data?.error?.message === 'string') {
			// the shared error envelope {"error": {"code", "field", "message"}}
			msg = err.data.error.message;
		} else if (err.data && err.data.detail) {
			msg = `${err.status}: ${err.data.detail}`;
		} else if (err.data && err.data.msg) {
			msg = `${err.status}: ${err.data.msg}`;
		}
		// a typed refusal names its reason (error.details.reason); callers localize it
		const reason = err.data?.error?.details?.reason;
		// `serverMessage` is the message of the error envelope, never the text of a transport failure
		const serverMessage = err.data?.error?.message;
		return {
			code: err.status ?? 400,
			msg,
			...(typeof reason === 'string' ? { reason } : {}),
			...(typeof serverMessage === 'string' ? { serverMessage } : {})
		};
	}
};

// Operations answer with their bare output object. withData exposes it under `data` (or a picked
// member of it) for call sites that read the payload there.
export async function withData(
	request: Promise<ApiResult>,
	pick?: (rsp: ApiResult) => unknown
): Promise<ApiResult> {
	const rsp = await request;
	return rsp.code === 200 ? { ...rsp, data: pick ? pick(rsp) : rsp } : rsp;
}

export async function getApi(url: string, query?: SearchParameters): Promise<ApiResult> {
	return requestApi('GET', url, query, null);
}

export async function postApi(
	url: string,
	// eslint-disable-next-line @typescript-eslint/no-explicit-any -- untyped JSON / server payload boundary
	body: RequestInit['body'] | Record<string, any>,
	query?: SearchParameters
): Promise<ApiResult> {
	return requestApi('POST', url, query, body);
}

async function accApiRequest(
	method: ApiType,
	path: string,
	// eslint-disable-next-line @typescript-eslint/no-explicit-any -- untyped JSON / server payload boundary
	body?: RequestInit['body'] | Record<string, any>,
	query?: SearchParameters
): Promise<ApiResult> {
	const accShot = { ...get(acc) };
	if (!get(site).apiReady) {
		return new Promise((resolve) => {
			site.update((s) => {
				s.apiReadyCbs.push(() => {
					const current = get(acc);
					if (!canResumeAccountRequest(method === 'GET', accShot, current)) {
						resolve({ code: 409, msg: 'account changed before request' });
						return;
					}
					accApiRequest(method, path, body, query).then(resolve);
				});
				return s;
			});
		});
	}
	return requestForAccount(accShot, method, `${accShot.url}/api/bot${path}`, query, body);
}

function requestForAccount(
	account: Pick<BotAccount, 'account' | 'token'>,
	method: ApiType,
	url: string,
	query?: SearchParameters,
	// eslint-disable-next-line @typescript-eslint/no-explicit-any -- untyped JSON / server payload boundary
	body?: RequestInit['body'] | Record<string, any>
): Promise<ApiResult> {
	if (!account.account || !account.token) {
		return Promise.resolve({ code: 401, msg: 'invalid account' });
	}
	const headers = {
		'X-Account': account.account,
		'X-Authorization': 'Bearer ' + account.token
	};
	return requestApi(method, url, query, body, headers);
}

export async function getAccApi(path: string, query?: SearchParameters): Promise<ApiResult> {
	return accApiRequest('GET', path, null, query);
}

export function getInspectResult(target: BotAccount): Promise<ApiResult> {
	const url = `${target.url.replace(/\/$/, '')}/api/inspect_result`;
	return requestForAccount(target, 'GET', url, { account: target.account });
}

export async function postAccApi(
	path: string,
	// eslint-disable-next-line @typescript-eslint/no-explicit-any -- untyped JSON / server payload boundary
	body: RequestInit['body'] | Record<string, any>,
	query?: SearchParameters
): Promise<ApiResult> {
	return accApiRequest('POST', path, body, query);
}
