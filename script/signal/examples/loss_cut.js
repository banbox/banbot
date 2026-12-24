// close any open position whose unrealized loss exceeds maxLoss
const meta = {name:'loss_cut', slot:'signal', capabilities:['query','notify','trade'], params:{maxLoss:0.05}};
function onTick(ctx) {
  for (const od of ctx.query.positions()) {
    if (od.symbol !== ctx.symbol || od.profitRate === null || od.profitRate > -ctx.params.maxLoss) continue;
    ctx.exit({orderId: od.id, tag: 'loss_cut'});
    ctx.notify('warn', `close ${od.symbol} #${od.id}: ${(od.profitRate * 100).toFixed(2)}%`);
  }
}
