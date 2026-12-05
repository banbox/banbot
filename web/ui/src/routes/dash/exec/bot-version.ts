type VersionResponse = { code: number; version?: unknown };

export async function readBotVersion(
  request: (path: '/version') => Promise<VersionResponse>,
  signal: AbortSignal,
  publish: (version: string | null) => void,
) {
  const response = await request('/version');
  if (signal.aborted) return;
  const version = response.code === 200 && typeof response.version === 'string' ? response.version.trim() : '';
  publish(version || null);
}
