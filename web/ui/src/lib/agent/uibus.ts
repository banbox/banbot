// UI command bus: the assistant panel executes `ui_cmd` events here and the
// page (currently the K-line chart) registers what it can display.
// Commands are display only and never trade; live pages stay read-only.
export const UI_PROTOCOL = 1;
export const UI_OPS = ['navigate', 'setWatchlist', 'addOverlay', 'highlight', 'clear'] as const;
export type UIOp = (typeof UI_OPS)[number];

export type UICmd = { id: string; op: string; args?: Record<string, unknown> };
export type UIOutcome = { applied: boolean; reason?: string; detail?: string };
export type UIHandler = {
	ops: readonly string[];
	run: (op: string, args: Record<string, unknown>) => Promise<UIOutcome> | UIOutcome;
};

const handlers: UIHandler[] = [];

/** The most recently registered handler that supports an op wins. Returns an unregister function. */
export function registerUIHandler(handler: UIHandler): () => void {
	handlers.push(handler);
	return () => {
		const i = handlers.lastIndexOf(handler);
		if (i >= 0) handlers.splice(i, 1);
	};
}

export function hasUIHandler(op?: string): boolean {
	return handlers.some((h) => !op || h.ops.includes(op));
}

/** Capabilities announced in the chat request so the backend only offers tools the page understands. */
export function uiCaps(): { v: number; ops: string[] } {
	return { v: UI_PROTOCOL, ops: [...UI_OPS] };
}

export async function runUICmd(cmd: UICmd, opts: { live: boolean }): Promise<UIOutcome> {
	if (!(UI_OPS as readonly string[]).includes(cmd.op)) return { applied: false, reason: 'ui_op_unsupported' };
	// Live pages are read-only: nothing that persists view state may run there.
	if (opts.live && cmd.op === 'setWatchlist') return { applied: false, reason: 'readonly_live' };
	const handler = [...handlers].reverse().find((h) => h.ops.includes(cmd.op));
	if (!handler) return { applied: false, reason: 'no_chart' };
	try {
		const outcome = await handler.run(cmd.op, cmd.args ?? {});
		return { applied: !!outcome.applied, reason: outcome.reason?.slice(0, 64), detail: outcome.detail?.slice(0, 200) };
	} catch (error) {
		return { applied: false, reason: 'ui_error', detail: error instanceof Error ? error.message.slice(0, 200) : undefined };
	}
}
