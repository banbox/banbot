package live

import (
	"context"
	"slices"
	"strconv"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/execution/hub"
	ledgerpkg "github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/factor/runner"
	"github.com/gofiber/fiber/v2"
)

type factorPosition struct {
	Strategy    ledgerpkg.StrategyID `json:"strategy"`
	Instrument  string               `json:"instrument"`
	SID         int32                `json:"sid"`
	TargetSteps *string              `json:"target_steps"`
	ActualSteps *string              `json:"actual_steps"`
	DeltaSteps  *string              `json:"delta_steps"`
}

type factorDashboardState struct {
	Enabled     bool                            `json:"enabled"`
	LedgerReady bool                            `json:"ledger_ready"`
	Hub         bool                            `json:"hub"`
	RebalanceMS int64                           `json:"rebalance_ms"`
	Positions   []factorPosition                `json:"positions"`
	PairStates  []runner.DashboardStrategyPairs `json:"pair_states,omitempty"`
}

func (h *apiHandlers) regFactorAPI(api fiber.Router) {
}

func (h *apiHandlers) factorConfigured() bool {
	cfg := h.configView()
	return cfg != nil && slices.ContainsFunc(cfg.Policies, func(p *config.RunPolicyConfig) bool {
		return p != nil && (p.IsEngine(config.EngineFactor) || p.More["engine"] == config.EngineFactor)
	})
}

func (h *apiHandlers) readFactorState(ctx context.Context) factorDashboardState {
	configured := h.factorConfigured()
	remote := h.deps.SharedExecution == nil && h.deps.HubOrderBridge != nil
	if remote && !configured {
		state := factorStateFromLedger(false, nil, nil)
		state.Hub = true
		return state
	}
	ledger := h.readDashboardLedger(ctx, true)
	state := factorStateFromLedger(configured || ledger.FactorOnly, h.readDashboardTargets(ctx, ledger), ledger.Snapshot)
	state.Hub = ledger.Mode == "hub"
	return state
}

func (h *apiHandlers) readDashboardTargets(ctx context.Context, ledger dashboardLedger) *hub.DashboardTargetPlan {
	if ledger.Mode == "embedded" {
		if view, err := h.deps.SharedExecution.LatestPlan(ctx); err == nil {
			return &hub.DashboardTargetPlan{
				DecisionMS: view.DecisionMS, Targets: view.Targets, CarriedTargets: view.CarriedTargets,
			}
		}
	}
	if hub, ok := ledger.Hub.(interface {
		DashboardTargets(context.Context, ledgerpkg.AccountKey) (*hub.DashboardTargetPlan, error)
	}); ok {
		if plan, err := hub.DashboardTargets(ctx, ledger.Account); err == nil {
			return plan
		}
	}
	return nil
}

func factorStateFromLedger(configured bool, plan *hub.DashboardTargetPlan, snapshot *ledgerpkg.AccountSnapshot) factorDashboardState {
	state := factorDashboardState{Enabled: configured, LedgerReady: snapshot != nil, Positions: []factorPosition{}}
	type lotKey struct {
		strategy   ledgerpkg.StrategyID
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
		carried := make(map[ledgerpkg.ExecutableTarget]bool, len(plan.CarriedTargets))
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
func factorLotSID(lot ledgerpkg.VirtualLotID) (int32, bool) {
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
