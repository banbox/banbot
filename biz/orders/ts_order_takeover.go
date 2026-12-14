package orders

import (
	exacct "github.com/banbox/banbot/execution/account"

	"crypto/sha256"
	"encoding/hex"
	"encoding/json"

	"github.com/banbox/banbot/execution/ledger"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/strat"
	"go.uber.org/zap"
)

// hubTakeoverScope names the strategies whose adopted external positions this
// robot renders: only the configured take_over_strat, and only when this robot
// declares it. Everything else (including no configuration) requests nothing,
// so the default projection request is unchanged.
func (m *TSOrderMgr) hubTakeoverScope() (string, ledger.StrategyID) {
	cfg := m.Deps.ConfigView()
	if cfg == nil || cfg.TakeOverStrat == "" {
		return "", ""
	}
	binding, ok := m.Config.Bridge.Strategies[cfg.TakeOverStrat]
	if !ok {
		return "", ""
	}
	return cfg.TakeOverStrat, binding.ID
}

// hubTakeoverOrderID is stable across restarts and journal loss: the same
// adopted lot always presents as the same order. 52 bits stay exact in JSON
// number consumers, like the random IDs of ordinary entries.
func hubTakeoverOrderID(strategy ledger.StrategyID, lot ledger.VirtualLotID) int64 {
	sum := sha256.Sum256([]byte("hub-takeover\x00" + string(strategy) + "\x00" + string(lot)))
	var id int64
	for _, c := range []byte(hex.EncodeToString(sum[:])[:13]) {
		id = id*16 + int64(hubHexDigit(c))
	}
	return id + 1
}

func hubHexDigit(c byte) int {
	if c >= 'a' {
		return int(c-'a') + 10
	}
	return int(c - '0')
}

// adoptTakeoversLocked renders lots the account owner adopted from external
// trades (take_over_strat) as strategy orders
// (the replay manager did the same): tag EnterTagThird, SourceInfo external_takeover, bound to
// the unique job of the strategy/symbol. Quantity, cost and ownership were
// committed by the owner; the robot only commits presentation metadata (so the
// regular exit can select the lot) and seeds its fill totals from the adoption
// record, since the adoption event itself was replayed without metadata.
// Callers hold m.mu and have fully replayed the page. A lot with no matching
// job yet is retried on the next poll, when jobs are bound.
func (m *TSOrderMgr) adoptTakeoversLocked(page exacct.TimeSeriesProjectionPage, records map[string]exacct.TimeSeriesProjectionRecord) error {
	name, id := m.hubTakeoverScope()
	if id == "" || len(page.Takeovers) == 0 {
		return nil
	}
	held := map[string]int64{}
	for _, l := range page.Snapshot.Lots {
		held[hubLotKey(l.Strategy, l.ID)] = l.SignedSteps
	}
	for _, adopted := range page.Takeovers {
		request := adopted.Attribution
		k := hubLotKey(request.Strategy, request.Lot)
		if request.Strategy != id || m.Journal.Lots[k] != nil {
			continue
		}
		record, bound := records[k]
		if held[k] == 0 {
			continue // Already flat: nothing to present or close.
		}
		var symbol string
		for candidate, instrument := range m.Config.Bridge.Instruments {
			if instrument.ID == request.Instrument.ID {
				symbol = candidate
				break
			}
		}
		if symbol == "" {
			m.warnTakeoverOnce(k, "adopted instrument is not declared by the Hub bridge", nil)
			continue
		}
		timeframe := ""
		if m.Deps.Core != nil {
			timeframe, _ = m.Deps.Core.StrategyTimeFrame(name, m.Deps.SymbolSid(symbol))
		}
		var job *strat.StratJob
		candidates := 0
		for identity, candidate := range m.Jobs {
			if identity.Strategy == name && identity.Symbol == symbol && (timeframe == "" || identity.TimeFrame == timeframe) {
				job = candidate
				candidates++
			}
		}
		if candidates == 0 {
			continue
		}
		if candidates != 1 || job == nil || job.Ins == nil {
			m.warnTakeoverOnce(k, "takeover timeframe is ambiguous; configure the runtime strategy/pair timeframe", nil)
			continue
		}
		if !bound {
			instrument := m.Config.Bridge.Instruments[symbol]
			quantity := absSharedSteps(request.ExpectedSignedSteps)
			price := adopted.Position.CostBasis.Div(dnum.NewFromInt(quantity).Mul(request.Instrument.QuantityStep).Mul(request.Instrument.ContractSize))
			amount := dnum.NewFromInt(quantity).Mul(instrument.QuantityStep).InexactFloat64()
			short := request.ExpectedSignedSteps < 0
			payload, err := json.Marshal(TimeSeriesEntryPayload{
				QuantitySteps: quantity, SID: int32(job.Ins.ID),
				Request:    strat.EnterReq{StratName: name, Tag: core.EnterTagThird, Short: short, Amount: amount, OrderType: core.OrderTypeMarket},
				SourceInfo: map[string]any{"external_takeover": request.ID, "external_source_event": adopted.SourceEventID, "entry_time_is_adoption": true},
			})
			if err != nil {
				return err
			}
			metadata := exacct.TimeSeriesMetadata{OrderID: hubTakeoverOrderID(request.Strategy, request.Lot), StrategyName: name, Symbol: symbol, TimeFrame: job.TimeFrame, EnterTag: core.EnterTagThird, Short: short, CreatedMS: request.AtMS, InitPrice: price, Payload: payload}
			if err = m.Config.Client.BindTimeSeriesTakeover(m.Ctx, m.Config.Account, exacct.TimeSeriesTakeoverBinding{Strategy: request.Strategy, Lot: request.Lot, Metadata: metadata}); err != nil {
				if m.Ctx.Err() != nil {
					return m.Ctx.Err()
				}
				m.warnTakeoverOnce(k, "owner refused the takeover binding", err)
				continue
			}
			record = exacct.TimeSeriesProjectionRecord{TimeSeriesLotKey: exacct.TimeSeriesLotKey{Strategy: request.Strategy, Lot: request.Lot}, Metadata: metadata}
		}
		entered := absSharedSteps(request.ExpectedSignedSteps)
		m.markDirtyLocked()
		delete(m.Journal.Retired, k) // held again: a new life of a lot dropped earlier
		m.Journal.Lots[k] = &HubProjectedLot{Record: record, LotTotals: LotTotals{Entered: entered, Fees: adopted.Position.Fees}, EntryCost: adopted.Position.CostBasis, EntryMS: request.AtMS}
	}
	return m.saveIfChangedLocked() // usually nothing was adopted: the idle poll passes here
}

func (m *TSOrderMgr) warnTakeoverOnce(key, msg string, err error) {
	if m.takeoverWarned == nil {
		m.takeoverWarned = map[string]bool{}
	}
	if m.takeoverWarned[key+msg] {
		return
	}
	m.takeoverWarned[key+msg] = true
	fields := []zap.Field{zap.String("lot", key)}
	if err != nil {
		fields = append(fields, zap.Error(err))
	}
	m.Deps.Logger().Warn("hub takeover not rendered: "+msg, fields...)
}

func absSharedSteps(steps int64) int64 {
	if steps < 0 {
		return -steps
	}
	return steps
}
