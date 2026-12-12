// UI command bus: the assistant panel executes `ui_cmd` events here and the
// page (currently the K-line chart) registers what it can display.
// Commands are display only and never trade; live pages stay read-only.
export const UI_PROTOCOL = 1;
export const UI_OPS = [
	'navigate',
	'setWatchlist',
	'addOverlay',
	'highlight',
	'clear',
	'openPage',
	'focusItem',
	'prefillForm',
	'openTaskPanel'
] as const;

/** Ops that change form or panel state; live pages never run them. */
export const LIVE_READONLY_OPS: readonly string[] = [
	'setWatchlist',
	'prefillForm',
	'openTaskPanel'
];
export type UIOp = (typeof UI_OPS)[number];

export type UICmd = { id: string; op: string; args?: Record<string, unknown> };
/** undo stays in the browser: it is never sent to the backend, which only needs applied/reason/detail. */
export type UIOutcome = {
	applied: boolean;
	reason?: string;
	detail?: string;
	undo?: () => void | Promise<void>;
};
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

// Forms and table rows register themselves while their page is mounted. The
// bus only fills or highlights; submitting is always the user's own action.
export type FormPrefill = (fields: Record<string, unknown>) => UIOutcome | Promise<UIOutcome>;
export type FocusTarget = (id: string) => boolean | Promise<boolean>;
const forms = new Map<string, FormPrefill>();
const focusTargets = new Map<string, FocusTarget>();

/** Registers a form for prefillForm. The latest registration for a name wins. */
export function registerFormPrefill(form: string, apply: FormPrefill): () => void {
	forms.set(form, apply);
	return () => {
		if (forms.get(form) === apply) forms.delete(form);
	};
}

/** Registers a table or list for focusItem. */
export function registerFocusTarget(kind: string, focus: FocusTarget): () => void {
	focusTargets.set(kind, focus);
	return () => {
		if (focusTargets.get(kind) === focus) focusTargets.delete(kind);
	};
}

async function runBuiltin(cmd: UICmd): Promise<UIOutcome | undefined> {
	const args = cmd.args ?? {};
	if (cmd.op === 'prefillForm') {
		const apply = typeof args.form === 'string' ? forms.get(args.form) : undefined;
		const fields = args.fields;
		if (!apply || !fields || typeof fields !== 'object' || Array.isArray(fields))
			return { applied: false, reason: 'form_not_open' };
		return apply(fields as Record<string, unknown>);
	}
	if (cmd.op === 'focusItem') {
		const focus = typeof args.kind === 'string' ? focusTargets.get(args.kind) : undefined;
		if (!focus || typeof args.id !== 'string') return { applied: false, reason: 'no_target' };
		return (await focus(args.id)) ? { applied: true } : { applied: false, reason: 'not_found' };
	}
	return undefined;
}

export async function runUICmd(cmd: UICmd, opts: { live: boolean }): Promise<UIOutcome> {
	if (!(UI_OPS as readonly string[]).includes(cmd.op))
		return { applied: false, reason: 'ui_op_unsupported' };
	// Live pages are read-only: nothing that persists view or form state may run there.
	if (opts.live && LIVE_READONLY_OPS.includes(cmd.op))
		return { applied: false, reason: 'readonly_live' };
	try {
		const handler = [...handlers].reverse().find((h) => h.ops.includes(cmd.op));
		const outcome = handler ? await handler.run(cmd.op, cmd.args ?? {}) : await runBuiltin(cmd);
		if (!outcome)
			return {
				applied: false,
				reason:
					cmd.op === 'openPage' || cmd.op === 'openTaskPanel' ? 'ui_op_unsupported' : 'no_chart'
			};
		const result: UIOutcome = { applied: !!outcome.applied };
		if (outcome.reason) result.reason = outcome.reason.slice(0, 64);
		if (outcome.detail) result.detail = outcome.detail.slice(0, 200);
		if (outcome.applied && typeof outcome.undo === 'function') result.undo = outcome.undo;
		return result;
	} catch (error) {
		return {
			applied: false,
			reason: 'ui_error',
			detail: error instanceof Error ? error.message.slice(0, 200) : undefined
		};
	}
}
