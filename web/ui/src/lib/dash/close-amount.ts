/** Decimal places needed to write a number, e.g. 0.000012 -> 6 (also for exponent notation). */
function decimals(value: number): number {
	const [digits, exp = '0'] = String(value).split('e');
	return Math.max(0, (digits.split('.')[1]?.length ?? 0) - Number(exp));
}

/**
 * The amount closing `percent` of a position holding `total`. It never exceeds the position: 100% is the position
 * itself, a part is rounded down to the position's own precision (a multiple of the instrument's lot step).
 */
export function closeAmount(total: number, percent: number): number {
	if (percent >= 100) return total;
	const scale = 10 ** Math.min(decimals(total), 15);
	// the epsilon absorbs binary noise such as 0.3 * 10 = 2.9999999999999996
	return Math.floor(((total * percent) / 100) * scale * (1 + 1e-12)) / scale;
}
