/** Tells whether a stored conversation got something new while the assistant drawer was closed. */
type Conversation = { id: string; last_seq: number; running: boolean };
type Seen = Record<string, number>;

export function unreadTracker(storage: { get(): string | null; set(value: string): void }) {
	let wasOpen = false;
	const load = (): Seen | undefined => {
		try {
			return JSON.parse(storage.get() ?? 'null') ?? undefined;
		} catch {
			return undefined;
		}
	};
	return (conversations: Conversation[], open: boolean) => {
		const seen = load();
		// Open now or until just now, or never looked before: what is finished counts as read.
		const read = open || wasOpen || !seen;
		wasOpen = open;
		if (read) {
			const next: Seen = {};
			for (const c of conversations) next[c.id] = c.running ? (seen?.[c.id] ?? 0) : c.last_seq;
			storage.set(JSON.stringify(next));
			return false;
		}
		return conversations.some((c) => !c.running && c.last_seq > (seen[c.id] ?? 0));
	};
}
