/**交易账户 */
export interface BotAccount {
	id: string;
	url: string;
	name: string;
	account: string;
	role: string;
	token: string;
	env?: string;
	market?: string;
	status?: string;
	dayDoneNum?: number;
	dayDonePft?: number;
	dayOpenNum?: number;
	dayOpenPft?: number;
	/** Currencies without a rate to the base currency: their orders are not in the day's profit sums. */
	fxUnavailable?: string[];
}

/** 
登录信息，对应多个交易账户和不同权限
*/
export interface BotTicket {
	url: string;
	user_name: string;
	/** 仅旧版本保存过明文密码：读取时仍可用，写回时会被清除，新数据不再包含该字段 */
	password?: string;
	env: string;
	market: string;
	name?: string; // bot name
	token?: string;
	accounts?: Record<string, string>;
	/** token 失效或需要验证码，需用户重新登录；凭证（地址、用户名）保留 */
	needs_login?: boolean;
}
