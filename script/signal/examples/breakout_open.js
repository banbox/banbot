const meta = {name:'breakout_open', slot:'signal', capabilities:['query','notify','trade'],
  warmup:60, params:{n:48, volMult:2, stopPct:0.03}};
function onBar(ctx) {
  const n = ctx.params.n, bars = ctx.bars;
  if (bars.length <= n) return;
  const prev = bars.slice(-n - 1, -1);
  const high = Math.max(...prev.map(b => b.high));
  const vol = prev.reduce((s, b) => s + b.volume, 0) / n;
  if (ctx.bar.close <= high || ctx.bar.volume < vol * ctx.params.volMult) return;
  if (ctx.query.positions().some(o => o.symbol === ctx.symbol)) return;
  ctx.enter({side: 'long', tag: 'breakout', stopLossPct: ctx.params.stopPct});
  ctx.notify('info', `breakout ${ctx.symbol} > ${high}`);
}
function onOrder(ctx) {
  // ctx.enter only submits: an entry refused or dropped afterwards arrives here
  if (ctx.change !== 'enter_rejected') return;
  ctx.notify('error', `breakout entry of ${ctx.symbol} rejected: ${ctx.order.reason}`);
}
