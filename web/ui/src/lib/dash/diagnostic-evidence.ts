import type { DiagnosticContext } from './diagnostics';

export function filterAudit<
	T extends {
		time_ms: number;
		order_id?: number | string;
		job?: { pair: string; strategy: string; tf: string };
	}
>(records: T[], context: DiagnosticContext): T[] {
	return records.filter((record) => {
		if (
			(context.start_ms && record.time_ms < context.start_ms) ||
			(context.end_ms && record.time_ms >= context.end_ms)
		)
			return false;
		if (context.order_id) return String(record.order_id) === context.order_id;
		return (
			(!context.pair || record.job?.pair === context.pair) &&
			(!context.strategy || record.job?.strategy === context.strategy) &&
			(!context.tf || record.job?.tf === context.tf)
		);
	});
}

export function filterDiagnosticLogs(text: string, context: DiagnosticContext): string {
	if (!context.pair && !context.order_id && !context.start_ms && !context.end_ms) return text;
	const timePrefix =
		/^(\d{4})\/(\d{2})\/(\d{2}) (\d{2}:\d{2}:\d{2}\.\d{3})(?: ([+-]\d{2}:\d{2}))?(?=\s|$)/;
	return text
		.split('\n')
		.filter((line) => {
			if (context.start_ms || context.end_ms) {
				const time = timePrefix.exec(line);
				if (!time) return false;
				const ms = Date.parse(`${time[1]}-${time[2]}-${time[3]}T${time[4]}${time[5] ?? 'Z'}`);
				if (
					!Number.isFinite(ms) ||
					(context.start_ms && ms < context.start_ms) ||
					(context.end_ms && ms >= context.end_ms)
				)
					return false;
			}
			if (!context.pair && !context.order_id) return true;
			if (context.pair && line.includes(context.pair)) return true;
			const id = /\b(?:order[_ ]?id|inout[_ ]?id)["']?\s*[:=]\s*["']?(\d+)\b/gi;
			return Boolean(
				context.order_id &&
				Array.from(line.matchAll(id)).some((match) => match[1] === context.order_id)
			);
		})
		.join('\n');
}
