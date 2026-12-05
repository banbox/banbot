export function chartToken(
  live: boolean,
  apiHost: string,
  account: { url: string; token: string }
): string {
  return live && apiHost && apiHost === account.url ? account.token : '';
}

export function ohlcvSocketOptions(apiHost: string, origin: string, token: string) {
  const url = new URL(apiHost.replace(/\/$/, '') + '/api/ws/ohlcv', origin);
  url.protocol = url.protocol === 'https:' ? 'wss:' : 'ws:';
  return {
    url,
    protocols: token ? ['banbot.ohlcv.v1', 'bearer.' + token] : []
  };
}
