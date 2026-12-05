export type DataSelection = {
  sid: number;
  exchange: string;
  market: string;
  timeframe: string;
  start_ms: number;
  end_ms: number;
};

export function dataSelection(params: Pick<URLSearchParams, 'get'>): DataSelection | null {
  const sid = Number(params.get('sid'));
  const start_ms = Number(params.get('start_ms'));
  const end_ms = Number(params.get('end_ms'));
  const exchange = params.get('exchange') ?? '';
  const market = params.get('market') ?? '';
  const timeframe = params.get('timeframe') ?? '';
  if (!Number.isSafeInteger(sid) || sid <= 0 || !exchange || !market || !/^\d+[a-zA-Z]+$/.test(timeframe) ||
      !Number.isSafeInteger(start_ms) || !Number.isSafeInteger(end_ms) || start_ms <= 0 || end_ms <= start_ms) return null;
  return { sid, exchange, market, timeframe, start_ms, end_ms };
}

export function dataSearch(selection: DataSelection): string {
  return new URLSearchParams(Object.entries(selection).map(([name, value]) => [name, String(value)])).toString();
}

export function trialSearch(task: number | string, trial: string): string {
  return new URLSearchParams({ optimization: String(task), trial }).toString();
}
