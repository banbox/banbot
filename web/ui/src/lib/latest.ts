/** Guards overlapping requests: call it when one starts, and the returned check says whether it is still the newest. */
export function latestOnly(): () => () => boolean {
	let newest = 0;
	return () => {
		const mine = ++newest;
		return () => mine === newest;
	};
}
