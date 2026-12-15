// The per-account role of the signed-in user (login `accounts`, api_server.users[].acc_roles): read, operate,
// trade or admin, where admin holds every role. The server enforces it; the UI only hides what would be refused.

/** Whether `role` may do what `needed` (any of the listed roles) allows. */
export function holdsRole(role: string | undefined, ...needed: string[]): boolean {
	const held = (role ?? '').toLowerCase();
	return held === 'admin' || needed.some((name) => name.toLowerCase() === held);
}
