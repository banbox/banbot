package ormo

// RescalePriceLevels multiplies the price LEVELS the order still waits on by ratio and reports whether anything
// changed: the pending entry trigger and limit price, the pending exit limit price, stop-loss and take-profit
// triggers (trigger, limit, range, the replaced trigger), take-profit ladder rungs (price, limit, absolute
// distance) and the trailing-stop activation and best prices.
//
// It is called when the price space of the order's instrument moves at an ex-date or a contract roll (see
// orm.AdjEvent.LevelRatio). What an order has already traded is left alone: filled quantities, average prices,
// costs and fees are restated, if at all, by the execution ledger (split and dividend events), never here.
func (i *InOutOrder) RescalePriceLevels(ratio float64) bool {
	if i == nil || i.IOrder == nil || ratio <= 0 || ratio == 1 {
		return false
	}
	changed := false
	scale := func(val *float64) bool {
		if *val == 0 {
			return false
		}
		*val *= ratio
		return true
	}
	entryPending := i.Enter == nil || i.Enter.Status < OdStatusClosed
	if entryPending {
		// The reference price ranges are measured from moves with the pending entry.
		if scale(&i.Stop) {
			i.DirtyMain, changed = true, true
		}
		if scale(&i.InitPrice) {
			i.DirtyMain, changed = true, true
		}
		if i.Enter != nil && scale(&i.Enter.Price) {
			i.DirtyEnter, changed = true, true
		}
	}
	if i.Exit != nil && i.Exit.Status < OdStatusClosed && scale(&i.Exit.Price) {
		i.DirtyExit, changed = true, true
	}
	i.loadInfo()
	for _, key := range []string{OdInfoStopLoss, OdInfoTakeProfit} {
		tg := i.GetExitTrigger(key)
		if tg == nil {
			continue
		}
		hit := scale(&tg.Range)
		for _, item := range []*ExitTrigger{tg.ExitTrigger, tg.Old} {
			if item != nil {
				hit = scale(&item.Price) || hit
				hit = scale(&item.Limit) || hit
			}
		}
		if hit {
			i.DirtyInfo, changed = true, true
			// an exchange-side trigger order has to follow: the edit listener re-submits it
			fireOdEdit(i, key)
		}
	}
	if ladder := i.GetTakeProfits(); ladder != nil {
		for _, rung := range ladder.Rungs {
			if rung == nil || rung.Done {
				continue
			}
			hit := scale(&rung.Price)
			hit = scale(&rung.Limit) || hit
			hit = scale(&rung.Val) || hit
			if hit {
				i.DirtyInfo, changed = true, true
			}
		}
	}
	for _, key := range []string{OdInfoActivePrice, OdInfoTrailingBest} {
		if val := i.GetInfoFloat64(key); val > 0 {
			i.Info[key] = val * ratio
			i.DirtyInfo, changed = true, true
		}
	}
	return changed
}
