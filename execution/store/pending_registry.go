package store

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/wireclone"
)

const (
	PendingBookStrategy ledger.StrategyID = "execution-pending"
	PendingBookName                       = "book-v1"
)

// LoadPendingBook reads the authoritative execution state, not facade metadata.
// An absent checkpoint is an empty book, including on accounts predating it.
//
// The book grows with every finished lot and is read on every quote tick, so an unchanged payload is decoded and
// validated once; each caller gets its own copy.
func (s *Store) LoadPendingBook(ctx context.Context) ([]ledger.PendingDefinition, error) {
	body, err := s.StrategyCheckpoint(ctx, PendingBookStrategy, PendingBookName)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if last := s.decodedBook.Load(); last != nil && bytes.Equal(last.body, body) {
		return clonePendingBook(last.definitions), nil
	}
	var definitions []ledger.PendingDefinition
	if err := json.Unmarshal(body, &definitions); err != nil {
		return nil, fmt.Errorf("execution: decode pending book: %w", err)
	}
	if err := ValidatePendingBook(definitions); err != nil {
		return nil, err
	}
	for _, definition := range definitions {
		if definition.Order.Entry.Account != s.Account() {
			return nil, errors.New("execution: pending book belongs to another account")
		}
	}
	s.decodedBook.Store(&decodedPendingBook{body: body, definitions: definitions})
	return clonePendingBook(definitions), nil
}

type decodedPendingBook struct {
	body        []byte
	definitions []ledger.PendingDefinition // never handed out: callers get a copy
}

var clonePendingBook = wireclone.Cloner[[]ledger.PendingDefinition]()

// PendingBookCheckpoint is committed with the plan that advanced its state.
func PendingBookCheckpoint(definitions []ledger.PendingDefinition) (StrategyCheckpoint, error) {
	if err := ValidatePendingBook(definitions); err != nil {
		return StrategyCheckpoint{}, err
	}
	ordered := append([]ledger.PendingDefinition{}, definitions...)
	sort.SliceStable(ordered, func(i, j int) bool { return PendingLess(&ordered[i].Order, &ordered[j].Order) })
	body, err := json.Marshal(ordered)
	if err != nil {
		return StrategyCheckpoint{}, err
	}
	return StrategyCheckpoint{Strategy: PendingBookStrategy, Name: PendingBookName, Payload: body}, nil
}

func ValidatePendingBook(definitions []ledger.PendingDefinition) error {
	type lotKey struct {
		strategy ledger.StrategyID
		lot      ledger.VirtualLotID
	}
	lots := make(map[lotKey]bool)
	intents := make(map[ledger.VirtualIntentID]bool)
	for _, definition := range definitions {
		order := definition.Order
		if err := definition.Instrument.Validate(); err != nil {
			return err
		}
		if err := definition.Policy.Validate(); err != nil {
			return err
		}
		if order.EntryFeedExpiry != nil {
			if err := order.EntryFeedExpiry.Validate(); err != nil {
				return err
			}
			if order.Entry.Conditions.StopBars != 0 {
				return errors.New("execution: pending entry cannot use two bar clocks")
			}
		}
		if order.OCOGroup != "" && !ValidOCOGroup(order.OCOGroup) || order.OCOSeq < 0 || order.OCOGroup == "" && order.OCOSeq != 0 {
			return errors.New("execution: invalid pending OCO group")
		}
		key := lotKey{order.Strategy, order.Lot}
		if lots[key] {
			return errors.New("execution: duplicate pending lot")
		}
		lots[key] = true
		sources := []*ledger.EligibleIntent{&order.Entry}
		if order.Exit != nil {
			sources = append(sources, order.Exit)
		}
		for _, source := range sources {
			if err := source.Validate(); err != nil {
				return err
			}
			if source.Strategy != order.Strategy || source.Lot != order.Lot || source.Instrument != definition.Instrument.ID || source.Account != order.Entry.Account {
				return errors.New("execution: pending source identity mismatch")
			}
			if intents[source.ID] {
				return errors.New("execution: duplicate pending source intent")
			}
			intents[source.ID] = true
		}
		if order.Entry.Kind != ledger.EntryIntent || order.Exit != nil && order.Exit.Kind != ledger.ExitIntent {
			return errors.New("execution: pending source kind mismatch")
		}
	}
	return nil
}
