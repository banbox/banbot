export const compareLimit = 8;

export function canCompareResults(tasks: { status: number }[]): boolean {
	return tasks.length === 2 && tasks.every((task) => task.status === 3);
}

export function comparisonIDs(value: string): string | null {
	const ids = value.split(',').map((id) => id.trim());
	if (ids.length < 2 || ids.length > compareLimit || !ids.every((id) => /^\+?\d+$/.test(id)))
		return null;
	const normalized = ids.map((id) => BigInt(id));
	if (
		normalized.some((id) => id < 1n || id > 9223372036854775807n) ||
		new Set(normalized).size !== ids.length
	)
		return null;
	return normalized.join(',');
}
