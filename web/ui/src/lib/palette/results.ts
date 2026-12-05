export type PaletteHit = {
  kind: string;
  label: string;
  id?: string;
  path?: string;
  exchange?: string;
  market?: string;
  pair?: string;
  strategy?: string;
  timeframe?: string;
};

export type PaletteItem = {
  label: string;
  category: string;
  href?: string;
  action?: () => void;
  aliases?: string[];
  detail?: string;
  reload?: boolean;
};

export function safeStrategyPath(path?: string): path is string {
  return !!path && path.endsWith('.go') && !/[:\\\u0000-\u001f\u007f]/.test(path) &&
    path.split('/').every(part => part && !part.startsWith('.'));
}

export function matchesPaletteItem(item: PaletteItem, query: string): boolean {
  const text = [item.label, item.category, ...(item.aliases ?? [])].join(' ').toLowerCase();
  return query.trim().toLowerCase().split(/\s+/).every(term => text.includes(term));
}

function route(path: string, params: Record<string, string>) {
  return `${path}?${new URLSearchParams(params)}`;
}

export function hitDestination(hit: PaletteHit, live: boolean): string | undefined {
  if (live) {
    switch (hit.kind) {
      case 'account': return '/dash/board';
      case 'strategy':
      case 'job':
        if (hit.strategy) {
          const filters: Record<string, string> = { strategy: hit.strategy };
          if (hit.pair) filters.pair = hit.pair;
          if (hit.timeframe) filters.tf = hit.timeframe;
          return route('/dash/strat_job', filters);
        }
        break;
      case 'symbol':
        if (hit.pair) return route('/dash/kline', { pair: hit.pair });
        break;
    }
    return;
  }

  if (hit.kind === 'strategy' && safeStrategyPath(hit.path)) {
    return route('/strategy', { path: hit.path });
  }
  if (!hit.id || !/^[1-9][0-9]{0,18}$/.test(hit.id)) return;
  switch (hit.kind) {
    case 'backtest': return route('/backtest/item', { id: hit.id });
    case 'download': return route('/data/download', { id: hit.id });
    case 'optimize': return route('/optimize', { id: hit.id });
    case 'symbol':
      if (hit.exchange && hit.market) {
        return route('/data/item', { id: hit.id, exchange: hit.exchange, market: hit.market });
      }
      break;
  }
}

export function isPaletteShortcut(event: Pick<KeyboardEvent,
  'altKey' | 'ctrlKey' | 'metaKey' | 'shiftKey' | 'key' | 'isComposing' | 'repeat'>): boolean {
  return (event.ctrlKey || event.metaKey) && !event.altKey && !event.shiftKey &&
    !event.isComposing && !event.repeat && event.key.toLowerCase() === 'k';
}
