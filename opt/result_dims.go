package opt

import (
	"cmp"
	"slices"

	"github.com/banbox/banbot/opt/report"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg/errs"
)

// DetailSchemaVersion is the schema_version written to detail.json. A file without the field predates versioning
// (version 0); the field set of version 1 is the legacy one plus schema_version, the market / asset / settle /
// policy groups (marketGrps, assetGrps, settleGrps, policyGrps) and the market / asset / settle / profitShare
// fields of RowItem.
const DetailSchemaVersion = 1

// DimUnknown titles the group of orders whose instrument has no market / asset / settlement currency known.
const DimUnknown = "unknown"

// orderDims is the market label, asset class and settlement currency of one order.
type orderDims struct{ market, asset, settle string }

// orderDimsOf resolves the report dimensions of every order once; it runs at report time only (never per bar or
// per fill): the instrument comes from the catalog, the settlement currency from the order's ledger.
func (r *BTResult) orderDimsOf(orders []*ormo.InOutOrder) []orderDims {
	deps := r.reportRuntimeDeps()
	dims := make([]orderDims, len(orders))
	for i, od := range orders {
		ins := deps.instrumentOf(od)
		var d orderDims
		if market := deps.marketOf(ins); market != nil {
			d.market = market.Label
		}
		d.settle = od.Currency()
		if ins != nil {
			d.asset = ins.Asset
			if d.settle == "" {
				d.settle = ins.Settle
				if d.settle == "" {
					d.settle = ins.Quote
				}
			}
		}
		dims[i] = d
	}
	return dims
}

func orDimUnknown(s string) string {
	if s == "" {
		return DimUnknown
	}
	return s
}

// groupByDims fills marketGrps, assetGrps, settleGrps and policyGrps (contribution of each market / asset class /
// settlement currency / policy) and stamps market, asset and settle on the pair groups. The groups carry the money
// and count fields and profitShare but no Sharpe / Sortino (those stay on the pair / tag groups: computing them
// per dimension would replay the order equity once more per group).
func (r *BTResult) groupByDims(orders []*ormo.InOutOrder) *errs.Error {
	dims := r.orderDimsOf(orders)
	deps := r.reportRuntimeDeps()
	index := make(map[*ormo.InOutOrder]int, len(orders))
	for i, od := range orders {
		index[od] = i
	}
	build := func(title func(od *ormo.InOutOrder, i int) string, stamp func(item *report.RowItem, d orderDims)) ([]*report.RowItem, *errs.Error) {
		groups, err := groupItemsWithDeps(orders, false, title, deps)
		if err != nil {
			return nil, err
		}
		// sorted before summing: the share total must not depend on map iteration order (float addition order)
		slices.SortFunc(groups, func(a, b *report.RowItem) int {
			if c := cmp.Compare(b.ProfitSum, a.ProfitSum); c != 0 {
				return c
			}
			return cmp.Compare(a.Title, b.Title)
		})
		var total float64
		for _, g := range groups {
			total += g.ProfitSum
			if stamp != nil && len(g.Orders) > 0 {
				stamp(g, dims[index[g.Orders[0]]])
			}
		}
		for _, g := range groups {
			if total != 0 {
				g.ProfitShare = g.ProfitSum / total
			}
		}
		return groups, nil
	}
	var err *errs.Error
	if r.MarketGrps, err = build(func(_ *ormo.InOutOrder, i int) string { return orDimUnknown(dims[i].market) },
		func(g *report.RowItem, d orderDims) { g.Market = d.market }); err != nil {
		return err
	}
	if r.AssetGrps, err = build(func(_ *ormo.InOutOrder, i int) string { return orDimUnknown(dims[i].asset) },
		func(g *report.RowItem, d orderDims) { g.Asset = d.asset }); err != nil {
		return err
	}
	if r.SettleGrps, err = build(func(_ *ormo.InOutOrder, i int) string { return orDimUnknown(dims[i].settle) },
		func(g *report.RowItem, d orderDims) { g.Settle = d.settle }); err != nil {
		return err
	}
	if r.PolicyGrps, err = build(func(od *ormo.InOutOrder, _ int) string { return orDimUnknown(od.Strategy) }, nil); err != nil {
		return err
	}
	for _, g := range r.PairGrps {
		if len(g.Orders) > 0 {
			d := dims[index[g.Orders[0]]]
			g.Market, g.Asset, g.Settle = d.market, d.asset, d.settle
		}
	}
	return nil
}
