// The problems of a factor run, from the analysis of a research job or from the results of a backtest report.
import type { Analysis } from './analysis';

export interface RunProblems {
	issues: { code: string; severity: string; message: string }[];
	incomplete: {
		strategy_id: string;
		decisions: number;
		incomplete: number;
		streams: {
			sid: number;
			source: string;
			timeframe: string;
			missing: number;
			invalid: number;
			first_grid_ms: number;
			last_grid_ms: number;
			found_event_ms?: number;
			want_event_ms?: number;
		}[];
	}[];
}

export function analysisProblems(analysis: Analysis | undefined): RunProblems {
	return {
		issues: analysis?.issues ?? [],
		incomplete: (analysis?.incomplete ?? []).map((run) => ({ ...run, streams: run.streams ?? [] }))
	};
}

// The stored unified report keeps the Go field names of factor/runner.Result.
export interface ReportResult {
	StrategyID: string;
	Decisions: number;
	Incomplete: number;
	Issues?: { code: string; severity: string; message: string }[] | null;
	IncompleteStreams?:
		| {
				SID: number;
				Source: string;
				TimeFrame: string;
				Missing: number;
				Invalid: number;
				FirstGridTime: number;
				LastGridTime: number;
				FoundEventTime?: number;
				WantEventTime?: number;
		  }[]
		| null;
}

export function reportProblems(result: ReportResult): RunProblems {
	return {
		issues: result.Issues ?? [],
		incomplete:
			result.Incomplete > 0
				? [
						{
							strategy_id: result.StrategyID,
							decisions: result.Decisions,
							incomplete: result.Incomplete,
							streams: (result.IncompleteStreams ?? []).map((s) => ({
								sid: s.SID,
								source: s.Source,
								timeframe: s.TimeFrame,
								missing: s.Missing,
								invalid: s.Invalid,
								first_grid_ms: s.FirstGridTime,
								last_grid_ms: s.LastGridTime,
								found_event_ms: s.FoundEventTime,
								want_event_ms: s.WantEventTime
							}))
						}
					]
				: []
	};
}
