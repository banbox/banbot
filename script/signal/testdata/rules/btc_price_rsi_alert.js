const meta = {name:'btc_price_rsi_alert', slot:'signal', capabilities:['notify'], stateVersion:1,
  warmup:100, params:{level:100000, rsiHigh:75}};
function onBar(ctx) {
  const c = ctx.bar.close, p = ctx.params, above = c >= p.level;
  if (ctx.state.above === false && above) ctx.notify('info', `${ctx.symbol} crossed ${p.level}: ${c}`, {price: c});
  ctx.state.above = above;
  const rsi = ctx.ta.rsi(14);
  if (rsi > p.rsiHigh && !ctx.state.hot) ctx.notify('warn', `${ctx.symbol} ${ctx.tf} RSI ${rsi.toFixed(1)}`);
  ctx.state.hot = rsi > p.rsiHigh;
}
