import type { RollingWindow, Trial } from '../optimize/api';

type Window = [start: number, end: number];

function readWindow(start: number, end: number): Window | undefined {
	if (
		Number.isSafeInteger(start) &&
		Number.isSafeInteger(end) &&
		start > 0 &&
		end > start &&
		end <= 8.64e15
	)
		return [start, end];
}

export function trialWindows(trial: Pick<Trial, 'start_ms' | 'end_ms'>, windows: RollingWindow[]) {
	const train = readWindow(trial.start_ms, trial.end_ms);
	if (!train) return {};

	const matches = windows.filter(
		(window) => window.train_start_ms === train[0] && window.train_end_ms === train[1]
	);
	const match = matches.length === 1 ? matches[0] : undefined;
	const test = match && readWindow(match.train_end_ms, match.test_end_ms);
	return { train, test, skipped: Boolean(test && match?.status === 'skipped') };
}
