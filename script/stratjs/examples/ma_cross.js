// Dual moving-average cross as a JS strategy: strategy slot, onData entry, trade intents only.
// Run it as the policy "js:ma_cross" after activating it in the script registry; the host decides whether an
// intent becomes an order (pre-authorization on real accounts).
const meta = {name: 'dual_ma', slot: 'strategy', capabilities: ['trade'], timeframes: ['1h'], warmup: 30,
  stateVersion: 1, params: {fast: {default: 5, min: 2, max: 30, int: true}, slow: {default: 20, min: 10, max: 100, int: true}}};

function onData(ctx) {
  const c = ctx.ta.cross(['sma', ctx.params.fast], ['sma', ctx.params.slow]);
  if (c === 1) ctx.enter({side: 'long', tag: 'ma_up'});
  else if (c === -1) ctx.exit({side: 'long', tag: 'ma_dn'});
}
