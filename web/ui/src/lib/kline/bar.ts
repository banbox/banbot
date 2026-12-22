import type { BarArr } from './types';

// The chart library takes objects with a timestamp; the live feed aggregates bars as tuples.
export function barToKLine([timestamp, open, high, low, close, volume]: BarArr) {
	return { timestamp, open, high, low, close, volume };
}
