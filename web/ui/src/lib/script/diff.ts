// Line diff for script versions (LCS on lines, bounded so a huge script cannot freeze the page).
export type DiffRow = { kind: 'same' | 'add' | 'del'; text: string; a?: number; b?: number };

const MAX_LINES = 3000;

export function diffLines(before: string, after: string): DiffRow[] {
	const a = before.split('\n'),
		b = after.split('\n');
	// Trim the common head/tail first: most edits touch a small window.
	let head = 0;
	while (head < a.length && head < b.length && a[head] === b[head]) head++;
	let tail = 0;
	while (
		tail < a.length - head &&
		tail < b.length - head &&
		a[a.length - 1 - tail] === b[b.length - 1 - tail]
	)
		tail++;
	const midA = a.slice(head, a.length - tail),
		midB = b.slice(head, b.length - tail);
	const rows: DiffRow[] = [];
	for (let i = 0; i < head; i++) rows.push({ kind: 'same', text: a[i], a: i + 1, b: i + 1 });
	if (midA.length > MAX_LINES || midB.length > MAX_LINES) {
		midA.forEach((text, i) => rows.push({ kind: 'del', text, a: head + i + 1 }));
		midB.forEach((text, i) => rows.push({ kind: 'add', text, b: head + i + 1 }));
	} else {
		const n = midA.length,
			m = midB.length;
		const lcs: Uint32Array[] = Array.from({ length: n + 1 }, () => new Uint32Array(m + 1));
		for (let i = n - 1; i >= 0; i--) {
			for (let j = m - 1; j >= 0; j--) {
				lcs[i][j] =
					midA[i] === midB[j] ? lcs[i + 1][j + 1] + 1 : Math.max(lcs[i + 1][j], lcs[i][j + 1]);
			}
		}
		let i = 0,
			j = 0;
		while (i < n || j < m) {
			if (i < n && j < m && midA[i] === midB[j]) {
				rows.push({ kind: 'same', text: midA[i], a: head + i + 1, b: head + j + 1 });
				i++;
				j++;
			} else if (i < n && (j === m || lcs[i + 1][j] >= lcs[i][j + 1])) {
				rows.push({ kind: 'del', text: midA[i], a: head + i + 1 });
				i++;
			} else {
				rows.push({ kind: 'add', text: midB[j], b: head + j + 1 });
				j++;
			}
		}
	}
	for (let k = 0; k < tail; k++) {
		rows.push({
			kind: 'same',
			text: a[a.length - tail + k],
			a: a.length - tail + k + 1,
			b: b.length - tail + k + 1
		});
	}
	return rows;
}

export const changedLines = (rows: DiffRow[]) => rows.filter((r) => r.kind !== 'same').length;

export type DiffView = DiffRow | { kind: 'skip'; count: number };

/** Keeps `context` unchanged lines around each change and folds the rest into one skip row. */
export function collapseDiff(rows: DiffRow[], context = 3): DiffView[] {
	const keep = new Array<boolean>(rows.length).fill(false);
	rows.forEach((row, i) => {
		if (row.kind === 'same') return;
		for (let k = Math.max(0, i - context); k <= Math.min(rows.length - 1, i + context); k++)
			keep[k] = true;
	});
	const out: DiffView[] = [];
	let skipped = 0;
	rows.forEach((row, i) => {
		if (keep[i]) {
			if (skipped) out.push({ kind: 'skip', count: skipped });
			skipped = 0;
			out.push(row);
		} else skipped++;
	});
	if (skipped) out.push({ kind: 'skip', count: skipped });
	return out;
}
