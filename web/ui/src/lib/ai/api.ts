// 研究端与实盘端的连接接口适配：路径与鉴权由 netio 按端区分。
import { getAccApi, getApi, postAccApi, postApi, type ApiResult } from '$lib/netio';
import { connectPaths, codeBody, type CodeForm } from './connect';

export function aiApi(live: boolean) {
	const paths = connectPaths(live);
	return {
		createCode: (form: CodeForm): Promise<ApiResult> =>
			(live ? postAccApi : postApi)(paths.code, codeBody(live, form)),
		tokens: (): Promise<ApiResult> => (live ? getAccApi : getApi)(paths.tokens),
		revoke: (id: string): Promise<ApiResult> => (live ? postAccApi : postApi)(paths.revoke, { id }),
		/** 实盘端：真实账户开关与熔断状态；读取失败时页面不作判断。只用第一页的标志位；条目分页见 dash/approvals。 */
		approvals: (cursor?: string): Promise<ApiResult> =>
			getAccApi('/approvals', cursor ? { cursor } : undefined),
		killSwitch: (): Promise<ApiResult> => getAccApi('/kill_switch')
	};
}
