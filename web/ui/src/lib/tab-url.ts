/** The address for a page whose tab is kept in `?tab=`, or undefined when it already shows it. */
export function tabUrl(href: string, tab: string, fallback: string): URL | undefined {
	const url = new URL(href);
	if ((url.searchParams.get('tab') ?? fallback) === tab) return;
	if (tab === fallback) url.searchParams.delete('tab');
	else url.searchParams.set('tab', tab);
	return url;
}
