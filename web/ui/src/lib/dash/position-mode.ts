// The position-mode state of an account (GET /position_mode) and the explicit switch (POST /position_mode).
// The server decides everything: the policy verdict, whether the venue can switch, and the typed refusal.

export type PositionModeName = 'oneway' | 'hedge';

export interface PositionModeIssue {
	code: string;
	message: string;
	switch_to?: PositionModeName;
	switchable: boolean;
}

export interface PositionModeState {
	policy: string;
	reported: string;
	effective?: string;
	switchable: boolean;
	issue?: PositionModeIssue;
	changed?: boolean;
	restart_required?: boolean;
}

// Reads the state out of an API result; a failed result has no state.
export function positionModeState(rsp: Record<string, unknown>): PositionModeState | undefined {
	if (rsp.code !== 200 || typeof rsp.policy !== 'string') return undefined;
	return rsp as unknown as PositionModeState;
}

// The mode the account can be switched to: the one the issue asks for, else the other one than it is in.
export function switchTarget(state: PositionModeState): PositionModeName | undefined {
	if (!state.switchable) return undefined;
	if (state.issue?.switch_to) return state.issue.switch_to;
	if (state.reported === 'hedge') return 'oneway';
	if (state.reported === 'oneway') return 'hedge';
	return undefined;
}

// Reasons of a refused or failed switch (error.details.reason of POST /position_mode, GET /position_mode).
export const positionModeReasons = [
	'open_positions_or_orders',
	'no_permission',
	'unsupported',
	'hub_robot',
	'invalid_mode',
	'mode_unreadable',
	'venue_refused'
] as const;
export type PositionModeReason = (typeof positionModeReasons)[number];

// The typed reason of a failed result; undefined when the server named none or one this UI does not know
// (the server's message is shown then).
export function refusalReason(rsp: Record<string, unknown>): PositionModeReason | undefined {
	return positionModeReasons.find((reason) => reason === rsp.reason);
}
