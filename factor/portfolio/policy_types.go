package fportfolio

import (
	"encoding/json"
	"maps"
	"slices"

	fcore "github.com/banbox/banbot/factor/core"
)

type PositionEvidence struct {
	Quantity          string                 `json:"quantity"`
	PendingQuantity   string                 `json:"pending_quantity,omitempty"`
	FirstFillTime     int64                  `json:"first_fill_time,omitempty"`
	EntryPrice        string                 `json:"entry_price,omitempty"`
	IncreasingPending bool                   `json:"increasing_pending,omitempty"`
	PendingUnknown    bool                   `json:"pending_unknown,omitempty"`
	Quantum           string                 `json:"quantum,omitempty"`
	FillEvents        []PositionFillEvidence `json:"fill_events,omitempty"`
}
type PositionFillEvidence struct {
	Quantity     string `json:"quantity"`
	LedgerCursor uint64 `json:"ledger_cursor"`
	PlanSequence uint64 `json:"plan_sequence"`
	AtMS         int64  `json:"at_ms"`
}
type PortfolioEvidence struct {
	Positions    map[int32]PositionEvidence
	Marks        map[int32]string
	StateVersion uint64
	LedgerCursor uint64
	State        json.RawMessage
	PlanSequence uint64
	Previous     *PortfolioTarget
}

// RiskReturnRow is one chronological cross-sectional return observation aligned across SIDs.
type RiskReturnRow struct {
	GridTime int64
	Returns  map[int32]float64
}

// CovarianceMatrix supplies a point-in-time symmetric PSD covariance matrix for declared SIDs.
type CovarianceMatrix struct {
	SIDs   []int32
	Matrix [][]float64
}

// SideRiskOptimizer computes nonnegative unit-sum weights (sum = 1, w_i >= 0) for one side's
// ordered chosen SIDs given a positive-diagonal PSD covariance matrix and side-aligned scores.
type SideRiskOptimizer func(method string, cov [][]float64, sideScores []float64, cfg AllocationConfig) ([]float64, error)

type PortfolioContext struct {
	Frame                  fcore.Frame
	Universe               fcore.Universe
	Ideal                  *TargetPortfolio
	Spec                   PortfolioSpec
	GridTime               int64
	BarMillis              int64
	ScoreName              string
	Positions              map[int32]PositionEvidence
	Marks                  map[int32]float64
	BarClose               map[int32]float64
	BarHigh                map[int32]float64
	BarLow                 map[int32]float64
	Groups                 map[int32]string
	Volatility             map[int32]float64
	Beta                   map[int32]float64
	ReturnHistory          []RiskReturnRow
	Covariance             *CovarianceMatrix
	AutoVolatilityFallback bool
	RiskOptimizer          SideRiskOptimizer
	AssetNames             map[int32]string
	SIDMappingVersion      string
	StateVersion           uint64
	LedgerCursor           uint64
	ForceExit              map[int32]string
	Previous               *PortfolioTarget
	PreserveIdealWeights   bool
	// Visible rule products are below explicit by_asset overrides. Callers
	// must freeze only PIT-visible versions in this read-only context.
	HoldingRules        map[int32]HoldingRule
	TransitionRules     map[int32]TransitionRule
	RebalanceDue        *bool
	CapitalLimit        float64
	RiskOnly            bool
	previousAllocations map[int32]Allocation
}
type PortfolioProposal struct {
	Target        *PortfolioTarget
	NextState     json.RawMessage
	Reasons       []Diagnostic
	AcceptanceID  string
	ReconcileSIDs []int32
	PlanSequence  uint64
	DecisionTime  int64
	ExpireAt      int64
}
type PortfolioPolicy interface {
	Propose(PortfolioContext, json.RawMessage) (PortfolioProposal, error)
}

// AssetForgetter is implemented by policies whose checkpoint can be scrubbed of instruments that left the
// point-in-time universe (data ended / hole). The returned checkpoint carries no trace of the SIDs (holding
// steps, exit state, cohort ownership), as if they had never been held; it must be deterministic.
type AssetForgetter interface {
	ForgetAssets(raw json.RawMessage, sids []int32) (json.RawMessage, error)
}

type PortfolioPolicyFactory func(PortfolioPolicyConfig) (PortfolioPolicy, error)

func ClonePositionEvidence(positions map[int32]PositionEvidence) map[int32]PositionEvidence {
	owned := maps.Clone(positions)
	for sid, p := range owned {
		p.FillEvents = slices.Clone(p.FillEvents)
		owned[sid] = p
	}
	return owned
}
func ClonePortfolioEvidence(e PortfolioEvidence) PortfolioEvidence {
	e.Positions = ClonePositionEvidence(e.Positions)
	e.Marks = maps.Clone(e.Marks)
	e.State = append(json.RawMessage(nil), e.State...)
	return e
}
func ClonePortfolioContext(c PortfolioContext) PortfolioContext {
	c.Frame = fcore.CloneFrame(c.Frame)
	c.Universe = fcore.CloneUniverse(c.Universe)
	c.Positions = ClonePositionEvidence(c.Positions)
	c.Marks = maps.Clone(c.Marks)
	c.BarClose = maps.Clone(c.BarClose)
	c.BarHigh = maps.Clone(c.BarHigh)
	c.BarLow = maps.Clone(c.BarLow)
	c.Groups = maps.Clone(c.Groups)
	c.Volatility = maps.Clone(c.Volatility)
	c.Beta = maps.Clone(c.Beta)
	if len(c.ReturnHistory) > 0 {
		rows := make([]RiskReturnRow, len(c.ReturnHistory))
		for i, r := range c.ReturnHistory {
			rows[i] = RiskReturnRow{GridTime: r.GridTime, Returns: maps.Clone(r.Returns)}
		}
		c.ReturnHistory = rows
	}
	if c.Covariance != nil {
		mat := make([][]float64, len(c.Covariance.Matrix))
		for i, row := range c.Covariance.Matrix {
			mat[i] = slices.Clone(row)
		}
		c.Covariance = &CovarianceMatrix{SIDs: slices.Clone(c.Covariance.SIDs), Matrix: mat}
	}
	c.AssetNames = maps.Clone(c.AssetNames)
	c.ForceExit = maps.Clone(c.ForceExit)
	c.HoldingRules = maps.Clone(c.HoldingRules)
	c.TransitionRules = maps.Clone(c.TransitionRules)
	if c.RebalanceDue != nil {
		v := *c.RebalanceDue
		c.RebalanceDue = &v
	}
	return c
}

type AssetLifecycle struct {
	FirstFillTime  int64      `json:"first_fill_time,omitempty"`
	EntryGrid      int64      `json:"entry_grid,omitempty"`
	EntryPrice     float64    `json:"entry_price,omitempty"`
	PeakPrice      float64    `json:"peak_price,omitempty"`
	RealizedEntry  bool       `json:"realized_entry,omitempty"`
	Direction      int        `json:"direction"`
	Exiting        bool       `json:"exiting,omitempty"`
	ExitStep       int        `json:"exit_step,omitempty"`
	AnchorQuantity string     `json:"anchor_quantity,omitempty"`
	AnchorWeight   float64    `json:"anchor_weight,omitempty"`
	Last           Allocation `json:"last"`
	CooldownUntil  int64      `json:"cooldown_until,omitempty"`
	Forced         bool       `json:"forced,omitempty"`
	Paused         bool       `json:"paused,omitempty"`
}
type CohortContribution struct {
	SID            int32             `json:"sid"`
	Planned        string            `json:"planned"`
	Filled         string            `json:"filled"`
	Weight         float64           `json:"weight"`
	Outstanding    bool              `json:"outstanding,omitempty"`
	EntrySequences []uint64          `json:"entry_sequences,omitempty"`
	EntryPlanned   map[uint64]string `json:"entry_planned,omitempty"`
}
type PortfolioCohort struct {
	ID            string               `json:"id"`
	Created       int64                `json:"created"`
	Expires       int64                `json:"expires"`
	EntryUntil    int64                `json:"entry_until"`
	Contributions []CohortContribution `json:"contributions"`
	PlanSequence  uint64               `json:"plan_sequence"`
}
type LifecycleState struct {
	Schema            int                       `json:"schema"`
	AccountID         string                    `json:"account_id"`
	StrategyID        string                    `json:"strategy_id"`
	Policy            string                    `json:"policy"`
	ConfigHash        string                    `json:"config_hash"`
	SIDMappingVersion string                    `json:"sid_mapping_version"`
	AssetIdentities   map[int32]string          `json:"asset_identities,omitempty"`
	LastGrid          int64                     `json:"last_grid"`
	LastRiskGrid      int64                     `json:"last_risk_grid,omitempty"`
	LastRound         int64                     `json:"last_round"`
	HasRound          bool                      `json:"has_round"`
	Sequence          uint64                    `json:"sequence"`
	LedgerCursor      uint64                    `json:"ledger_cursor"`
	Assets            map[int32]*AssetLifecycle `json:"assets"`
	Cohorts           []PortfolioCohort         `json:"cohorts,omitempty"`
}

const MaxPortfolioStateBytes = 1 << 20
const MaxPortfolioActiveAssets = 4096
