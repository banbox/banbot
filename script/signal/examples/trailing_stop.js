// trailing stop: arms after +activate, exits on callback from the best price
const meta = {name:'trailing_stop', slot:'signal', capabilities:['query','data.read','notify','trade'],
  stateVersion:1, params:{activate:0.01, callback:0.02}};
function onTick(ctx) {
  const price = ctx.data.ticker().last, seen = {};
  for (const od of ctx.query.positions()) {
    if (od.symbol !== ctx.symbol) continue;
    const dir = od.short ? -1 : 1;
    const s = ctx.state[od.id] || {best: od.enterPrice, armed: false};
    s.best = od.short ? Math.min(s.best, price) : Math.max(s.best, price);
    if (!s.armed && dir * (s.best / od.enterPrice - 1) >= ctx.params.activate) s.armed = true;
    if (s.armed) {
      const stop = s.best * (1 - dir * ctx.params.callback);
      ctx.setStop({orderId: od.id, price: stop});          // the bot's software stop, tighten only
      if (dir * (price - stop) <= 0) ctx.exit({orderId: od.id, tag: 'trail'});
    }
    seen[od.id] = s;
  }
  for (const k of Object.keys(ctx.state)) delete ctx.state[k];
  Object.assign(ctx.state, seen);                          // forget closed orders
}
function onOrder(ctx) {
  // an entry that ended without any fill never was a position: drop what was tracked for it
  if (ctx.change === 'enter_rejected') delete ctx.state[ctx.order.id];
}
