package account

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"sort"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banexg/utils"
)

func admissionCheckpointOf(state store.AdmissionStatus) (store.StrategyCheckpoint, error) {
	body, err := json.Marshal(state)
	return store.StrategyCheckpoint{Strategy: "account-risk", Name: store.AdmissionCheckpoint, Payload: body}, err
}

// SetAdmissionPolicy registers or replaces one registrant's account limits.
func (b *SharedAccountBorrow) SetAdmissionPolicy(caller context.Context, registrant string, policy store.AdmissionPolicy) error {
	if !ledger.CanonicalID(registrant) || len(registrant) > 512 {
		return errors.New("execution: invalid admission registrant")
	}
	if err := policy.Validate(); err != nil {
		return err
	}
	return b.Use(func(s *SharedAccount) error {
		ctx, done := JoinedOperationContext(b.Ctx, caller)
		defer done()
		state, err := s.AccountStore.AdmissionState(ctx)
		if err != nil {
			return err
		}
		current, exists := state.Registrants[registrant]
		if policy.Enabled() && exists && current == policy || !policy.Enabled() && !exists {
			return nil
		}
		registrants := make(map[string]store.AdmissionPolicy, len(state.Registrants)+1)
		for name, p := range state.Registrants {
			registrants[name] = p
		}
		if policy.Enabled() {
			registrants[registrant] = policy
		} else {
			delete(registrants, registrant)
		}
		state.Registrants = registrants
		state.Recompute()
		checkpoint, err := admissionCheckpointOf(state)
		if err != nil {
			return err
		}
		return s.AccountStore.SaveStrategyCheckpoint(ctx, checkpoint.Strategy, checkpoint.Name, checkpoint.Payload)
	})
}

// AdmissionStatus returns the durable admission state.
func (b *SharedAccountBorrow) AdmissionStatus(caller context.Context) (store.AdmissionStatus, error) {
	var status store.AdmissionStatus
	err := b.Use(func(s *SharedAccount) error {
		ctx, done := JoinedOperationContext(b.Ctx, caller)
		defer done()
		var err error
		status, err = s.AccountStore.AdmissionState(ctx)
		return err
	})
	return status, err
}

// admissionRound returns the round of a create: the label of the bar its
// request belongs to, or 0 when the request has no timeframe window. The owner
// holds no trading calendars, so a robot whose instrument trades in sessions
// supplies the label (TimeSeriesMetadata.RoundMS); without one the round is the
// fixed-length epoch period of the timeframe, the grid of an always-open market.
func admissionRound(m *store.TimeSeriesMetadata) int64 {
	if m == nil || m.TimeFrame == "ws" {
		return 0
	}
	if m.RoundMS > 0 {
		return m.RoundMS
	}
	seconds, err := utils.TFToSecSafe(m.TimeFrame)
	if err != nil || seconds <= 0 {
		return 0
	}
	span := int64(seconds) * 1000
	at := m.CreatedMS
	if at >= 100000000000 {
		at = utils.AlignTfMSecs(at, span)
	} else {
		at = at / span * span
	}
	return max(int64(1), at)
}

// countOpenTimeSeries counts distinct time-series lots that are held or have an
// active unfilled entry, stopping once limit is reached.
func (s *SharedAccount) countOpenTimeSeries(ctx context.Context, snapshot ledger.AccountSnapshot, definitions []ledger.PendingDefinition, limit int) (int, error) {
	type key struct {
		strategy ledger.StrategyID
		lot      ledger.VirtualLotID
	}
	seen := map[key]bool{}
	var keys []key
	add := func(k key) {
		if !seen[k] {
			seen[k] = true
			keys = append(keys, k)
		}
	}
	for _, lot := range snapshot.Lots {
		if lot.SignedSteps != 0 {
			add(key{lot.Strategy, lot.ID})
		}
	}
	for _, d := range definitions {
		o := d.Order
		if !o.Canceled && o.Entry.State != ledger.Expired && o.Entry.State != ledger.Canceled && o.Entry.QuantitySteps > o.Entry.FilledSteps {
			add(key{o.Strategy, o.Lot})
		}
	}
	sort.Slice(keys, func(a, b int) bool {
		if keys[a].strategy != keys[b].strategy {
			return keys[a].strategy < keys[b].strategy
		}
		return keys[a].lot < keys[b].lot
	})
	count := 0
	for _, k := range keys {
		if !ledger.CanonicalID(string(k.strategy)) || !ledger.CanonicalID(string(k.lot)) {
			continue
		}
		_, err := s.AccountStore.StrategyCheckpoint(ctx, k.strategy, TimeSeriesMetadataName(k.lot))
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return 0, err
		}
		if count++; limit > 0 && count >= limit {
			break
		}
	}
	return count, nil
}

// admitTimeSeriesCreate enforces the account admission policy for a new
// time-series entry. It returns the checkpoint to commit with the command when
// the round counter changed, or a typed admission_limit rejection.
func (s *SharedAccount) admitTimeSeriesCreate(ctx context.Context, c PendingCommand, snapshot ledger.AccountSnapshot, definitions []ledger.PendingDefinition) ([]store.StrategyCheckpoint, error) {
	if c.Metadata == nil {
		return nil, nil
	}
	state, err := s.AccountStore.AdmissionState(ctx)
	if err != nil {
		return nil, err
	}
	policy := state.Policy
	if !policy.Enabled() {
		return nil, nil
	}
	if policy.MaxOpenOrders > 0 {
		open, err := s.countOpenTimeSeries(ctx, snapshot, definitions, policy.MaxOpenOrders)
		if err != nil {
			return nil, err
		}
		if open >= policy.MaxOpenOrders {
			return nil, ledger.RejectedAt(RejectAdmissionLimit, "execution: account max_open_orders reached", ledger.RejectionScope{Strategy: c.Strategy, Lot: c.Lot, Instrument: c.Create.Instrument, Kind: ledger.EntryIntent})
		}
	}
	round := admissionRound(c.Metadata)
	if policy.MaxSimulOpen <= 0 || round == 0 {
		return nil, nil
	}
	if round > state.WindowStartMS {
		state.WindowStartMS, state.WindowEntries = round, 0
	}
	if state.WindowEntries >= policy.MaxSimulOpen {
		return nil, ledger.RejectedAt(RejectAdmissionLimit, "execution: account max_simul_open reached", ledger.RejectionScope{Strategy: c.Strategy, Lot: c.Lot, Instrument: c.Create.Instrument, Kind: ledger.EntryIntent})
	}
	state.WindowEntries++
	checkpoint, err := admissionCheckpointOf(state)
	if err != nil {
		return nil, err
	}
	return []store.StrategyCheckpoint{checkpoint}, nil
}
