// A lazily loaded part of the app could not be fetched: typically this tab still runs the build from before
// the robot was upgraded. Offer a reload, without ever turning a lasting failure into a loop. No $lib
// imports, so node --test can load this file.

const KEY = 'banbot-chunk-reload';
/** A failure this soon after a reload is not cured by another one. */
export const RELOAD_GRACE_MS = 60_000;

export interface ChunkRecovery {
	/** Asks the user; the page is reloaded only on true, so unsaved input is never lost unasked. */
	ask: () => Promise<boolean>;
	reload: () => void;
	storage: () => Pick<Storage, 'getItem' | 'setItem'>;
	now?: () => number;
}

export function chunkRecovery({ ask, reload, storage, now = Date.now }: ChunkRecovery) {
	let asking = false;
	const lastReload = () => {
		try {
			return Number(storage().getItem(KEY)) || 0;
		} catch {
			return 0; // storage may be blocked; the question still keeps the user in charge
		}
	};
	return async () => {
		if (asking || now() - lastReload() < RELOAD_GRACE_MS) return;
		asking = true;
		try {
			if (!(await ask())) return;
			try {
				storage().setItem(KEY, String(now()));
			} catch {
				// see lastReload
			}
			reload();
		} finally {
			asking = false;
		}
	};
}
