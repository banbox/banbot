package portfolio

import (
	"context"
	"slices"
	"strconv"
	"strings"

	"github.com/banbox/banbot/biz"

	"github.com/banbox/banbot/config"
	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/web/live/common"
)

type factorPosition struct {
	Strategy    ledger.StrategyID `json:"strategy"`
	Instrument  string            `json:"instrument"`
	SID         int32             `json:"sid"`
	TargetSteps *string           `json:"target_steps"`
	ActualSteps *string           `json:"actual_steps"`
	DeltaSteps  *string           `json:"delta_steps"`
}

type FactorDashboardState struct {
	Enabled     bool                            `json:"enabled"`
	LedgerReady bool                            `json:"ledger_ready"`
	Hub         bool                            `json:"hub"`
	RebalanceMS int64                           `json:"rebalance_ms"`
	Positions   []factorPosition                `json:"positions"`
	PairStates  []runner.DashboardStrategyPairs `json:"pair_states,omitempty"`
}

func (h *Portfolio) FactorConfigured() bool {
	cfg := h.ConfigView()
	return cfg != nil && slices.ContainsFunc(cfg.Policies, func(p *config.RunPolicyConfig) bool {
		return p != nil && (p.IsEngine(config.EngineFactor) || p.More["engine"] == config.EngineFactor)
	})
}

func (h *Portfolio) readFactorState(ctx context.Context) FactorDashboardState {
	configured := h.FactorConfigured()
	ledger0 := h.DashboardLedgerBinding(false)
	remote := !ledger0.HasOwner() && ledger0.Mode == biz.LedgerHub && !ledger0.FactorOnly
	if remote && !configured {
		state := FactorStateFromLedger(false, nil, nil)
		state.Hub = true
		return state
	}
	ledger := h.ReadDashboardLedger(ctx, true)
	state := FactorStateFromLedger(configured || ledger.FactorOnly, h.ReadDashboardTargets(ctx, ledger), ledger.Snapshot)
	state.Hub = ledger.Mode == biz.LedgerHub
	return state
}

func (h *Portfolio) ReadDashboardTargets(ctx context.Context, ledger common.DashboardLedger) *exacct.DashboardTargetPlan {
	return ledger.Targets(ctx)
}

func FactorStateFromLedger(configured bool, plan *exacct.DashboardTargetPlan, snapshot *ledger.AccountSnapshot) FactorDashboardState {
	state := FactorDashboardState{Enabled: configured, LedgerReady: snapshot != nil, Positions: []factorPosition{}}
	type lotKey struct {
		strategy   ledger.StrategyID
		instrument string
		sid        int32
	}
	rows := make(map[lotKey]factorPosition)
	actual := make(map[lotKey]int64)
	if snapshot != nil {
		for _, lot := range snapshot.Lots {
			sid, ok := factorLotSID(lot.ID)
			if !ok {
				continue
			}
			state.Enabled = true
			if lot.SignedSteps == 0 {
				continue
			}
			key := lotKey{lot.Strategy, lot.Instrument.ID, sid}
			actual[key] = lot.SignedSteps
			rows[key] = factorPosition{Strategy: key.strategy, Instrument: key.instrument, SID: sid, ActualSteps: formatFactorSteps(lot.SignedSteps)}
		}
	}
	if plan != nil {
		carried := make(map[ledger.ExecutableTarget]bool, len(plan.CarriedTargets))
		for _, target := range plan.CarriedTargets {
			carried[target] = true
		}
		for _, target := range plan.Targets {
			sid, ok := factorLotSID(target.Lot)
			if !ok {
				continue
			}
			state.Enabled = true
			if !carried[target] {
				state.RebalanceMS = plan.DecisionMS
			}
			key := lotKey{target.Strategy, target.Instrument, sid}
			row := factorPosition{Strategy: key.strategy, Instrument: key.instrument, SID: sid, TargetSteps: formatFactorSteps(target.SignedSteps)}
			if snapshot != nil {
				steps := actual[key]
				row.ActualSteps = formatFactorSteps(steps)
				row.DeltaSteps = formatFactorSteps(target.SignedSteps - steps)
			}
			rows[key] = row
		}
	}
	for _, row := range rows {
		state.Positions = append(state.Positions, row)
	}
	slices.SortFunc(state.Positions, func(a, b factorPosition) int {
		if order := strings.Compare(string(a.Strategy), string(b.Strategy)); order != 0 {
			return order
		}
		if order := strings.Compare(a.Instrument, b.Instrument); order != 0 {
			return order
		}
		return int(a.SID) - int(b.SID)
	})
	return state
}

// Factor execution names virtual lots by SID, scoped by the strategy and instrument.
func factorLotSID(lot ledger.VirtualLotID) (int32, bool) {
	value, ok := strings.CutPrefix(string(lot), "factor:")
	if !ok {
		return 0, false
	}
	sid, err := strconv.ParseInt(value, 10, 32)
	return int32(sid), err == nil && sid > 0
}

func formatFactorSteps(steps int64) *string {
	text := strconv.FormatInt(steps, 10)
	return &text
}
