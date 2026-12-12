const patterns = {
	process: /\b(?:bot|robot|process|panic|shutdown|signal)\b/i,
	market: /\b(?:market data|public (?:execution )?feed|k-?lines?|ohlcv|spider|quotes?)\b/i,
	connection: /\b(?:connect(?:ed|ion|ing)?|disconnect(?:ed|ion)?|hub|sender|venue reads)\b/i,
	reconciliation: /\b(?:reconcil\w*|recover\w*|uncertain|pending tick)\b/i
};

export type LogTopic = keyof typeof patterns;

export function logTopic(value: string | null): LogTopic | '' {
	return value && Object.hasOwn(patterns, value) ? (value as LogTopic) : '';
}

export function filterLogs(text: string, topic: LogTopic | ''): string {
	return topic
		? text
				.split('\n')
				.filter((line) => patterns[topic].test(line))
				.join('\n')
		: text;
}
