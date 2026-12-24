type VisibilityDoc = Pick<Document, 'hidden' | 'addEventListener' | 'removeEventListener'>;

/** Runs `run` now and every `ms` while the tab is visible; returns the stop function. */
export function pollWhileVisible(
	run: () => unknown,
	ms: number,
	doc: VisibilityDoc = document
): () => void {
	let timer: ReturnType<typeof setInterval> | undefined;
	const sync = () => {
		clearInterval(timer);
		timer = undefined;
		if (doc.hidden) return;
		void run();
		timer = setInterval(() => void run(), ms);
	};
	doc.addEventListener('visibilitychange', sync);
	sync();
	return () => {
		doc.removeEventListener('visibilitychange', sync);
		clearInterval(timer);
	};
}
