package live

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/execution"
	"github.com/gofiber/fiber/v2"
)

type factorPosition struct {
	Strategy    execution.StrategyID `json:"strategy"`
	Instrument  string               `json:"instrument"`
	SID         int32                `json:"sid"`
	TargetSteps *string              `json:"target_steps"`
	ActualSteps *string              `json:"actual_steps"`
	DeltaSteps  *string              `json:"delta_steps"`
}

type factorDashboardState struct {
	Enabled     bool             `json:"enabled"`
	LedgerReady bool             `json:"ledger_ready"`
	Hub         bool             `json:"hub"`
	RebalanceMS int64            `json:"rebalance_ms"`
	Positions   []factorPosition `json:"positions"`
}

func (h *apiHandlers) regFactorAPI(api fiber.Router) {
	api.Get("/factor_state", h.getFactorState)
}

func (h *apiHandlers) getFactorState(c *fiber.Ctx) error {
	return wrapAccount(c, func(account string) error {
		if h.runtime() && h.deps.DefaultAccount != "" && h.deps.DefaultAccount != account {
			return fiber.ErrForbidden
		}
		ctx, cancel := context.WithTimeout(c.UserContext(), 3*time.Second)
		defer cancel()
		return c.JSON(h.readFactorState(ctx))
	})
}

func (h *apiHandlers) readFactorState(ctx context.Context) factorDashboardState {
	var plan *execution.DashboardTargetPlan
	var snapshot *execution.AccountSnapshot
	var remote bool
	configured := false
	if cfg := h.configView(); cfg != nil {
		configured = slices.ContainsFunc(cfg.RunPolicy, func(p *config.RunPolicyConfig) bool {
			return p != nil && p.More["engine"] == config.EngineFactor
		})
	}
	if h.runtime() {
		switch {
		case h.deps.SharedExecution != nil:
			owner := h.deps.SharedExecution
			if view, err := owner.LatestPlan(ctx); err == nil {
				plan = &execution.DashboardTargetPlan{
					DecisionMS: view.DecisionMS, Targets: view.Targets, CarriedTargets: view.CarriedTargets,
				}
			}
			if view, err := owner.Snapshot(ctx); err == nil {
				snapshot = &view
			}
		case h.deps.HubOrderBridge != nil:
			bridge := h.deps.HubOrderBridge
			remote = true
			if configured && bridge.Client != nil {
				if view, err := bridge.Client.Snapshot(ctx, bridge.Account); err == nil {
					snapshot = &view
				}
				if hub, ok := bridge.Client.(interface {
					DashboardTargets(context.Context, execution.AccountKey) (*execution.DashboardTargetPlan, error)
				}); ok {
					if view, err := hub.DashboardTargets(ctx, bridge.Account); err == nil {
						plan = view
					}
				}
			}
		default:
			// A standalone reader exists only for a bound factor-only Hub runtime.
			remote = biz.BoundHubAccountReader(*h.deps) != nil
			configured = configured || remote
		}
	}
	state := factorStateFromLedger(configured, plan, snapshot)
	state.Hub = remote
	return state
}

func factorStateFromLedger(configured bool, plan *execution.DashboardTargetPlan, snapshot *execution.AccountSnapshot) factorDashboardState {
	state := factorDashboardState{Enabled: configured, LedgerReady: snapshot != nil, Positions: []factorPosition{}}
	type lotKey struct {
		strategy   execution.StrategyID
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
		carried := make(map[execution.ExecutableTarget]bool, len(plan.CarriedTargets))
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
func factorLotSID(lot execution.VirtualLotID) (int32, bool) {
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
