import * as m from '../paraglide/messages';
import { getLocale, localizeHref } from '../paraglide/runtime';
import { hitDestination, type PaletteHit, type PaletteItem } from './results';

type Message = (inputs?: Record<string, never>, options?: { locale?: 'en-US' | 'zh-CN' }) => string;
type Page = [path: string, title: Message, searchAlias?: Message];
export type DashboardCapabilities = Partial<
	Record<'logs' | 'config' | 'rebate' | 'tools', boolean>
>;

const devPages: Page[] = [
	['/', m.home],
	['/strategy', m.strategy],
	['/backtest', m.backtest_history],
	['/backtest/compare', m.bt_compare],
	['/optimize', m.optimize],
	['/factor', m.u5_factor_nav],
	['/data', m.data],
	['/data/series', m.palette_series],
	['/data/diagnostics', m.u4_diagnostics_nav],
	['/kline', m.kline],
	['/data/series?view=export', m.series_export_title],
	['/data/diagnostics/audit', m.u4_audit_title],
	['/tasks', m.task_center],
	['/bots', m.lb_nav_bots, m.nav_live_dashboard],
	['/setting', m.setting],
	['/agent', m.agent_settings_title],
	['/ai', m.ai_title, m.ai_hint_text],
	['/script', m.palette_scripts, m.sc_nav]
];
const dashPages: Page[] = [
	['/dash/board', m.home],
	['/dash/strat_job', m.strat_job],
	['/dash/order', m.order],
	['/dash/exec', m.exec_title, m.version],
	['/dash/risk', m.exec_risk_title],
	['/dash/advice', m.advice_title],
	['/dash/kline', m.kline],
	['/dash/series', m.data],
	['/dash/perf', m.perf],
	['/dash/approvals', m.approvals_title],
	['/dash/inspect', m.inspect_title],
	['/dash/audit', m.live_audit],
	['/dash/setting', m.config],
	['/dash/agent', m.agent_settings_title],
	['/dash/ai', m.ai_title, m.ai_hint_text],
	['/dash/ai/safety', m.ais_nav, m.ais_title],
	['/dash/script', m.palette_scripts, m.sc_nav],
	['/dash/rebate', m.rebate],
	['/dash/tool', m.tools],
	['/dash/factor', m.factor_title]
];
const devHelp: Page[] = [
	['guide/init_project', m.palette_help_project],
	['guide/strat_custom', m.palette_help_strategy],
	['guide/backtest', m.palette_help_backtest],
	['guide/hyperopt', m.palette_help_optimize],
	['guide/database', m.palette_help_data],
	['guide/configuration', m.palette_help_config]
];
const dashHelp: Page[] = [
	['guide/live_trading', m.palette_help_live],
	['guide/bot_usage', m.palette_help_dash],
	['guide/execution', m.palette_help_execution]
];

function namedItem(
	title: Message,
	category: Message,
	destination: Pick<PaletteItem, 'href' | 'action'>,
	searchAlias?: Message
): PaletteItem {
	const messages = searchAlias ? [title, category, searchAlias] : [title, category];
	const aliases = (['en-US', 'zh-CN'] as const).flatMap((locale) =>
		messages.map((message) => message({}, { locale }))
	);
	return { label: title(), category: category(), aliases, ...destination };
}

export function localItems(
	live: boolean,
	capabilities: DashboardCapabilities,
	hasFactor: boolean,
	openLogs?: () => void,
	buildProject?: () => void
): PaletteItem[] {
	const pages = (live ? dashPages : devPages).filter(([path]) => {
		switch (path) {
			case '/dash/factor':
				return hasFactor;
			case '/dash/setting':
				return capabilities.config === true;
			case '/dash/rebate':
				return capabilities.rebate === true;
			case '/dash/tool':
				return capabilities.tools === true;
			default:
				return true;
		}
	});
	const commands: PaletteItem[] = [];
	if (!live) {
		commands.push(
			namedItem(m.palette_new_backtest, m.palette_action, { href: localizeHref('/backtest/new') })
		);
		commands.push(namedItem(m.deploy_paper, m.palette_action, { href: localizeHref('/trade') }));
		if (buildProject) commands.push(namedItem(m.build, m.palette_action, { action: buildProject }));
	}
	if (openLogs)
		commands.push(namedItem(m.palette_open_logs, m.palette_action, { action: openLogs }));
	if (live && capabilities.logs === true) {
		commands.push(
			namedItem(m.palette_open_logs, m.palette_action, { href: localizeHref('/dash/log') })
		);
	}
	return [
		...commands,
		...pages.map(([path, title, searchAlias]) =>
			namedItem(title, m.palette_page, { href: localizeHref(path) }, searchAlias)
		),
		...[['', m.document] satisfies Page, ...(live ? dashHelp : devHelp)].map(([path, title]) =>
			namedItem(title, m.palette_help, { href: `https://docs.banbot.site/${getLocale()}/${path}` })
		)
	];
}

/** "Ask the assistant: <what was typed>" as the last row, so a page match still wins Enter. */
export function askItem(query: string, ask: (text: string) => void): PaletteItem | undefined {
	const text = query.replace(/\s+/g, ' ').trim();
	if (!text) return undefined;
	const shown = text.length > 60 ? text.slice(0, 59) + '…' : text;
	return {
		label: m.palette_ask_ai({ text: shown }),
		category: m.palette_category_ai(),
		action: () => ask(text)
	};
}

export function remoteItems(hits: PaletteHit[], live: boolean): PaletteItem[] {
	const categories: Record<string, Message> = {
		strategy: m.strategy,
		job: m.strat_job,
		account: m.account,
		symbol: m.pair,
		backtest: m.backtest,
		download: m.download,
		optimize: m.optimize
	};
	return hits.flatMap((hit) => {
		if (!hit || typeof hit.label !== 'string') return [];
		const href = hitDestination(hit, live);
		if (!href) return [];
		const category = categories[hit.kind]();
		const label =
			hit.id && ['backtest', 'download', 'optimize'].includes(hit.kind)
				? `${category} #${hit.id}`
				: hit.label;
		return [
			{
				label,
				category,
				href: localizeHref(href),
				detail:
					hit.kind === 'symbol' && !live
						? [hit.venue, hit.market].filter(Boolean).join(' / ')
						: hit.path,
				reload: hit.kind === 'backtest' || hit.kind === 'symbol'
			}
		];
	});
}
