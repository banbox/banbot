import assert from 'node:assert/strict';
import test from 'node:test';
import { analysisProblems, reportProblems } from './problems.ts';

test('analysis and report problems share one shape', () => {
	const fromAnalysis = analysisProblems({
		issues: null,
		incomplete: [{ strategy_id: 'M', decisions: 0, incomplete: 4, streams: null }]
	});
	assert.deepEqual(fromAnalysis, {
		issues: [],
		incomplete: [{ strategy_id: 'M', decisions: 0, incomplete: 4, streams: [] }]
	});
	assert.deepEqual(reportProblems({ StrategyID: 'M', Decisions: 1, Incomplete: 0 }), {
		issues: [],
		incomplete: []
	});
	const stream = {
		SID: 1,
		Source: 'kline',
		TimeFrame: '1h',
		Missing: 1,
		Invalid: 3,
		FirstGridTime: 10,
		LastGridTime: 20,
		FoundEventTime: 5,
		WantEventTime: 10
	};
	const [run] = reportProblems({
		StrategyID: 'M',
		Decisions: 0,
		Incomplete: 4,
		IncompleteStreams: [stream]
	}).incomplete;
	assert.equal(run.streams[0].first_grid_ms, 10);
	assert.equal(run.streams[0].found_event_ms, 5);
});
