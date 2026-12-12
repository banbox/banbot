export type NotificationChannel = { id?: number; type: string; scope: string; enabled: boolean };

export const notificationTestReasons = [
	'disabled',
	'unsupported',
	'unverified_relay',
	'invalid_config',
	'timeout',
	'connection_failed',
	'provider_rejected',
	'invalid_response',
	'partial_delivery'
] as const;
export type NotificationTestReason = (typeof notificationTestReasons)[number];

export function canSendNotificationTest(delivery: unknown, channels: NotificationChannel[]) {
	return (
		delivery === 'available' &&
		channels.some(
			(channel) =>
				channel.enabled &&
				typeof channel.id === 'number' &&
				Number.isSafeInteger(channel.id) &&
				channel.id > 0 &&
				['email', 'telegram', 'wework'].includes(channel.type)
		)
	);
}

export function notificationTestResults(raw: unknown, channels: NotificationChannel[]) {
	if (!Array.isArray(raw)) return;
	const ids = new Set(channels.map((channel) => channel.id));
	const results: Record<
		number,
		{ status: 'sent' | 'failed' | 'skipped'; reason?: NotificationTestReason }
	> = {};
	for (const result of raw) {
		if (typeof result?.id !== 'number' || !ids.has(result.id)) continue;
		const { status, reason } = result;
		if (status === 'sent' || status === 'failed' || status === 'skipped') {
			results[result.id] = {
				status,
				reason: notificationTestReasons.find((known) => known === reason)
			};
		}
	}
	if (Object.keys(results).length) return results;
}
