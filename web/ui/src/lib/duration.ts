export type DurationUnits = { days: string; hours: string; mins: string };

/**
 * A time span in its two largest units ("2 days 3 hours", "15 mins"), never rounded up to a larger unit.
 * Spans under a minute read in seconds.
 */
export function fmtSpan(seconds: number, units: DurationUnits): string {
	const total = Math.max(0, Math.floor(seconds));
	if (total < 60) return `${total}s`;
	const parts: [number, string][] = [
		[Math.floor(total / 86400), units.days],
		[Math.floor((total % 86400) / 3600), units.hours],
		[Math.floor((total % 3600) / 60), units.mins]
	];
	const first = parts.findIndex(([value]) => value > 0);
	return parts
		.slice(first, first + 2)
		.filter(([value]) => value > 0)
		.map(([value, unit]) => `${value}${unit}`)
		.join(' ');
}
