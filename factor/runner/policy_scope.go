package runner

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"

	"github.com/banbox/banbot/execution/ledger"
	faccount "github.com/banbox/banbot/factor/account"
	fportfolio "github.com/banbox/banbot/factor/portfolio"
)

// RetainPolicyScope prepares a fresh generation's execution-only membership.
// It does not inherit accepted policy state or alter ranking/data membership.
// The returned owned config must also be used by the subscription planner.
func (l *Live) RetainPolicyScope(previous *Live, snapshot ledger.AccountSnapshot) (Config, error) {
	var old Config
	var oldAccount *faccount.AccountSink
	if previous != nil {
		previous.mu.Lock()
		old = previous.c
		if account, ok := previous.sink.(*faccount.AccountSink); ok {
			oldAccount = account
		}
		previous.mu.Unlock()
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	config, err := CloneConfig(l.c)
	if err != nil {
		return Config{}, err
	}
	if l.policy == nil {
		return config, nil
	}
	if l.liveStarted || l.stopped || l.warmGridCount != 0 {
		return Config{}, errors.New("runner: policy scope retention must precede candidate warmup")
	}
	if previous != nil && (config.StrategyID != old.StrategyID || config.AccountID != old.AccountID) {
		return Config{}, errors.New("runner: policy scope owner changed")
	}
	account, ok := l.sink.(*faccount.AccountSink)
	if !ok {
		return Config{}, errors.New("runner: automatic policy scope requires native account evidence")
	}
	checkpoint, evidence, err := account.LoadPolicyCheckpoint(l.ctx, config.StrategyID)
	if err != nil {
		return Config{}, err
	}
	metadata, symbols, funding := mergeRetainedMetadata(checkpoint.Instruments, checkpoint.SIDMap, checkpoint.FundingInstruments, old, oldAccount, account, config)
	activeIDs := map[string]ledger.Instrument{}
	collectActivePolicyInstruments(activeIDs, snapshot, config.StrategyID)
	collectActivePolicyInstruments(activeIDs, evidence.Snapshot, config.StrategyID)
	for _, intent := range evidence.PendingIntents {
		if intent.QuantitySteps > intent.FilledSteps {
			for _, i := range metadata {
				if i.ID == intent.Instrument {
					activeIDs[i.ID] = i
					break
				}
			}
		}
	}
	selected, err := selectActivePolicySIDs(activeIDs, metadata)
	if err != nil {
		return Config{}, err
	}
	if checkpoint.Target != nil {
		for sid, a := range checkpoint.Target.Allocations() {
			if a.Value != "0" {
				selected[sid] = true
			}
		}
	}
	if config.Manifest.Portfolio.Policy == "lifecycle-v1" && len(checkpoint.State) > 0 {
		if err := selectLifecycleSIDs(selected, checkpoint.State, l.clock); err != nil {
			return Config{}, err
		}
	}
	if config.Snapshot.SIDMap == nil {
		config.Snapshot.SIDMap = map[int32]string{}
	}
	if config.Execution.Instruments == nil {
		config.Execution.Instruments = map[int32]ledger.Instrument{}
	}
	copyAccount := account.CopyForScope()
	if err := applyRetainedScope(&config, copyAccount, selected, metadata, symbols, funding); err != nil {
		return Config{}, err
	}
	slices.Sort(config.Snapshot.Universe.Tracked)
	config.Snapshot.Universe.Tracked = slices.Compact(config.Snapshot.Universe.Tracked)
	copyAccount.PolicySIDMap = maps.Clone(config.Snapshot.SIDMap)
	l.c = config
	l.sink = copyAccount
	return CloneConfig(config)
}

// mergeRetainedMetadata builds the SID -> instrument, symbol and funding
// instrument maps from the persisted checkpoint, the previous generation and
// the current account. Earlier sources win except where noted by the fill order.
func mergeRetainedMetadata(cpInstruments map[int32]ledger.Instrument, cpSIDMap map[int32]string, cpFunding map[int32]ledger.Instrument, old Config, oldAccount, account *faccount.AccountSink, config Config) (metadata map[int32]ledger.Instrument, symbols map[int32]string, funding map[int32]ledger.Instrument) {
	metadata = maps.Clone(cpInstruments)
	if metadata == nil {
		metadata = map[int32]ledger.Instrument{}
	}
	symbols = maps.Clone(cpSIDMap)
	if symbols == nil {
		symbols = map[int32]string{}
	}
	funding = maps.Clone(cpFunding)
	if funding == nil {
		funding = map[int32]ledger.Instrument{}
	}
	for sid, instrument := range old.Execution.Instruments {
		metadata[sid] = instrument
	}
	for sid, symbol := range old.Snapshot.SIDMap {
		symbols[sid] = symbol
	}
	if oldAccount != nil {
		for sid, i := range oldAccount.Instruments {
			metadata[sid] = i
		}
		for sid, i := range oldAccount.FundingInstruments {
			funding[sid] = i
		}
	}
	for sid, i := range account.Instruments {
		if _, exists := metadata[sid]; !exists {
			metadata[sid] = i
		}
	}
	for sid, symbol := range config.Snapshot.SIDMap {
		if _, exists := symbols[sid]; !exists {
			symbols[sid] = symbol
		}
	}
	return metadata, symbols, funding
}

// collectActivePolicyInstruments records instruments with open lots or
// unfilled allocations of the strategy in snap.
func collectActivePolicyInstruments(activeIDs map[string]ledger.Instrument, snap ledger.AccountSnapshot, strategy string) {
	for _, lot := range snap.Lots {
		if lot.Strategy == ledger.StrategyID(strategy) && lot.SignedSteps != 0 {
			activeIDs[lot.Instrument.ID] = lot.Instrument
		}
	}
	for _, order := range snap.Orders {
		for _, a := range order.Intent.Allocations {
			if a.Strategy == ledger.StrategyID(strategy) && a.Steps > order.AllocationFilled[a.ID] {
				activeIDs[order.Intent.Instrument.ID] = order.Intent.Instrument
			}
		}
	}
}

// selectActivePolicySIDs maps active instrument ids to SIDs, requiring stable units.
func selectActivePolicySIDs(activeIDs map[string]ledger.Instrument, metadata map[int32]ledger.Instrument) (map[int32]bool, error) {
	selected := map[int32]bool{}
	for id, instrument := range activeIDs {
		found := false
		for sid, i := range metadata {
			if i.ID == id {
				if !reflect.DeepEqual(i, instrument) {
					return nil, fmt.Errorf("runner: retained instrument %s units changed", id)
				}
				selected[sid] = true
				found = true
			}
		}
		if !found {
			return nil, fmt.Errorf("runner: active policy instrument %s has no stable SID metadata", id)
		}
	}
	return selected, nil
}

// selectLifecycleSIDs adds assets and cohorts of the lifecycle state that still
// carry non-zero exposure at now.
func selectLifecycleSIDs(selected map[int32]bool, raw []byte, clock func() int64) error {
	var state fportfolio.LifecycleState
	if err := json.Unmarshal(raw, &state); err != nil {
		return err
	}
	for sid, a := range state.Assets {
		if a.Last.Value != "" && a.Last.Value != "0" {
			selected[sid] = true
		}
	}
	for _, cohort := range state.Cohorts {
		for _, x := range cohort.Contributions {
			if x.Outstanding || x.Filled != "" && x.Filled != "0" || cohort.Expires > clock() && x.Planned != "" && x.Planned != "0" {
				selected[x.SID] = true
			}
		}
	}
	return nil
}

// applyRetainedScope installs the selected SIDs' symbols, units and funding
// instruments into the config and the account copy, rejecting identity drift.
func applyRetainedScope(config *Config, copyAccount *faccount.AccountSink, selected map[int32]bool, metadata map[int32]ledger.Instrument, symbols map[int32]string, funding map[int32]ledger.Instrument) error {
	for sid := range selected {
		symbol := symbols[sid]
		instrument, present := metadata[sid]
		if symbol == "" || !present {
			return fmt.Errorf("runner: retained policy SID %d lacks persisted symbol/units", sid)
		}
		if next := config.Snapshot.SIDMap[sid]; next != "" && next != symbol {
			return fmt.Errorf("runner: retained policy SID %d identity changed", sid)
		}
		if next, ok := config.Execution.Instruments[sid]; ok && !reflect.DeepEqual(next, instrument) {
			return fmt.Errorf("runner: retained policy SID %d execution units changed", sid)
		}
		config.Snapshot.SIDMap[sid] = symbol
		config.Execution.Instruments[sid] = instrument
		copyAccount.Instruments[sid] = instrument
		config.Snapshot.Universe.Tracked = append(config.Snapshot.Universe.Tracked, sid)
		for fundingSID, i := range funding {
			if i.ID == instrument.ID {
				if next, ok := copyAccount.FundingInstruments[fundingSID]; ok && !reflect.DeepEqual(next, i) {
					return fmt.Errorf("runner: retained funding SID %d units changed", fundingSID)
				}
				copyAccount.FundingInstruments[fundingSID] = i
			}
		}
	}
	return nil
}
