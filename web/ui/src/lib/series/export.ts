import { csvCell } from '../results/research.ts';
import { seriesCell } from './values.ts';

export type SeriesExportRow = {
	time_ms: number;
	end_ms: number;
	closed: boolean;
	values: Record<string, unknown>;
};

export function seriesCSV(rows: SeriesExportRow[], fields: string[]): string {
	const header = [
		'time_ms',
		'end_ms',
		'closed',
		...fields.map((field) => csvCell(`values.${field}`))
	];
	const lines = rows.map((row) => {
		const values = fields.map((field) => {
			const cell = seriesCell(row.values ?? {}, field);
			if (cell.kind === 'missing') return '';
			if (cell.kind === 'null') return 'null';
			if (cell.kind === 'string' || cell.kind === 'json') return csvCell(cell.text);
			return cell.text;
		});
		return [row.time_ms, row.end_ms, row.closed, ...values].join(',');
	});
	return [header.join(','), ...lines].join('\r\n') + '\r\n';
}
