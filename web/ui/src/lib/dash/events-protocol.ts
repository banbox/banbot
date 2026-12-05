export type DashboardTopic = 'orders' | 'balance' | 'jobs' | 'logs' | 'execution' | 'lifecycle';

export function dashboardReceiver(topics: DashboardTopic[], eventOnly: DashboardTopic[] = []) {
  let first = true;
  let seq = 0;
  return (message: unknown): DashboardTopic[] | undefined => {
    if (typeof message !== 'object' || message === null ||
        !('topics' in message) || !Array.isArray(message.topics)) return;

    let refreshAll = first;
    const isChange = 'seq' in message;
    if (isChange) {
      const next = message.seq;
      if (typeof next !== 'number' || !Number.isSafeInteger(next) || next <= 0) return;
      if (next <= seq) return [];
      refreshAll ||= next !== seq + 1;
      seq = next;
    }
    first = false;
    // Each connection begins with a snapshot request. Older servers start
    // with a periodic hint, which also triggers the reconnect refresh.
    if (refreshAll || ('snapshot' in message && message.snapshot === true)) return topics;
    const names = message.topics;
    return topics.filter(topic => names.includes(topic) && (isChange || !eventOnly.includes(topic)));
  };
}
