const meta = {name:'funding_volume_watch', slot:'signal', capabilities:['data.read','notify'],
  warmup:96, params:{funding:0.0008, volZ:4}};
function onBar(ctx) {
  const f = ctx.data.funding();               // {rate, nextFundingMs} or null (spot)
  if (f && Math.abs(f.rate) >= ctx.params.funding)
    ctx.notify('warn', `${ctx.symbol} funding ${(f.rate * 100).toFixed(3)}%`, {rate: f.rate});
  const v = ctx.bars.slice(0, -1).map(b => b.volume);
  if (v.length < 20) return;
  const mean = v.reduce((a, b) => a + b, 0) / v.length;
  const sd = Math.sqrt(v.reduce((a, b) => a + (b - mean) ** 2, 0) / v.length);
  const z = sd > 0 ? (ctx.bar.volume - mean) / sd : 0;
  if (z >= ctx.params.volZ) ctx.notify('warn', `${ctx.symbol} volume z=${z.toFixed(1)}`, {z});
}
