package account

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sort"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

type TimeSeriesLotKey struct {
	Strategy ledger.StrategyID
	Lot      ledger.VirtualLotID
}

// Lots includes already projected terminal lots which no longer occur in the
// active snapshot. The owner also discovers keys from pending orders and events.
type TimeSeriesProjectionRequest struct {
	Name  string
	Limit int
	Lots  []TimeSeriesLotKey
	// Takeovers lists the strategies whose adopted external positions the
	// caller renders. Empty (the default) returns none.
	Takeovers []ledger.StrategyID `json:",omitempty"`
	// Since is the Token of a page the caller still holds for this request: while nothing changed the Hub
	// answers Unchanged instead of the page. A caller sends it only to a Hub that returned a Token.
	Since string `json:",omitempty"`
}

type TimeSeriesProjectionRecord struct {
	TimeSeriesLotKey
	Metadata store.TimeSeriesMetadata
}

// TimeSeriesProjectionPage is captured under account admission. Events are a
// bounded prefix after Cursor; Snapshot may be newer than that prefix. Consumers
// must derive callback deltas from Events, not from snapshot differences.
type TimeSeriesProjectionPage struct {
	Cursor     int64
	Snapshot   ledger.AccountSnapshot
	Pending    []ledger.PendingDefinition
	Records    []TimeSeriesProjectionRecord
	Events     []store.CommittedEvent
	Reconciled bool
	// Takeovers are the automatic-takeover records of the requested
	// strategies. Additive: empty unless the request asked for them.
	Takeovers []store.AutoTakeoverRecord `json:",omitempty"`
	// Token identifies the state this page was read from; Unchanged reports that the state named by
	// request.Since is still current, and the page then carries nothing else.
	Token     string `json:",omitempty"`
	Unchanged bool   `json:",omitempty"`
}

// TimeSeriesProjectionPort is the robot-facing seam. Implementations never
// expose a Store or accept transaction closures from a robot.
type TimeSeriesProjectionPort interface {
	TimeSeriesProjection(context.Context, TimeSeriesProjectionRequest) (TimeSeriesProjectionPage, error)
	AdvanceProjection(context.Context, string, int64) error
}

func (b *SharedAccountBorrow) TimeSeriesProjection(ctx context.Context, request TimeSeriesProjectionRequest) (TimeSeriesProjectionPage, error) {
	var page TimeSeriesProjectionPage
	if !ledger.CanonicalID(request.Name) || request.Limit < 1 || request.Limit > 10000 || len(request.Lots) > 10000 || len(request.Takeovers) > 64 {
		return page, errors.New("execution: invalid time-series projection request")
	}
	err := b.Use(func(s *SharedAccount) error {
		return s.Owner.DoLocal(s.Owner.Token(), func(ownerCtx context.Context) error {
			scope, done := JoinedOperationContext(ownerCtx, ctx)
			defer done()
			var err error
			page.Cursor, err = s.AccountStore.ProjectionCursor(scope, request.Name)
			if err != nil {
				return err
			}
			page.Snapshot, err = s.AccountStore.Snapshot(scope)
			if err != nil {
				return err
			}
			page.Events, err = s.AccountStore.EventsAfter(scope, page.Cursor, request.Limit)
			if err != nil {
				return err
			}
			page.Pending, err = s.AccountStore.LoadPendingBook(scope)
			if err != nil {
				return err
			}
			page.Reconciled = s.Ready
			keys := map[TimeSeriesLotKey]bool{}
			add := func(strategy ledger.StrategyID, lot ledger.VirtualLotID) {
				if strategy != "" && lot != "" {
					keys[TimeSeriesLotKey{strategy, lot}] = true
				}
			}
			for _, key := range request.Lots {
				if !ledger.CanonicalID(string(key.Strategy)) || !ledger.CanonicalID(string(key.Lot)) {
					return errors.New("execution: invalid projection lot")
				}
				add(key.Strategy, key.Lot)
			}
			for _, lot := range page.Snapshot.Lots {
				add(lot.Strategy, lot.ID)
			}
			for _, definition := range page.Pending {
				add(definition.Order.Strategy, definition.Order.Lot)
			}
			for _, event := range page.Events {
				for _, entry := range event.Ledger {
					add(entry.Strategy, entry.Lot)
				}
				switch event.Kind {
				case "StrategyAccepted":
					var accepted store.StrategyAcceptedEvent
					if err := json.Unmarshal(event.Payload, &accepted); err != nil {
						return err
					}
					add(accepted.Strategy, accepted.Lot)
				case "OrderState":
					var changed store.OrderStateEvent
					if err := json.Unmarshal(event.Payload, &changed); err != nil {
						return err
					}
					for _, allocation := range changed.Allocations {
						add(allocation.Strategy, allocation.Lot)
					}
				}
			}
			ordered := make([]TimeSeriesLotKey, 0, len(keys))
			for key := range keys {
				ordered = append(ordered, key)
			}
			sort.Slice(ordered, func(i, j int) bool {
				if ordered[i].Strategy != ordered[j].Strategy {
					return ordered[i].Strategy < ordered[j].Strategy
				}
				return ordered[i].Lot < ordered[j].Lot
			})
			for _, key := range ordered {
				body, err := s.AccountStore.StrategyCheckpoint(scope, key.Strategy, TimeSeriesMetadataName(key.Lot))
				if errors.Is(err, sql.ErrNoRows) {
					continue
				} // Factor lots have no TS metadata.
				if err != nil {
					return err
				}
				record := TimeSeriesProjectionRecord{TimeSeriesLotKey: key}
				if err := json.Unmarshal(body, &record.Metadata); err != nil {
					return err
				}
				page.Records = append(page.Records, record)
			}
			page.Takeovers, err = takeoverRecordsFor(scope, s.AccountStore, request.Takeovers)
			return err
		})
	})
	return page, err
}

// TimeSeriesProjectionToken identifies everything a projection page is read from. It is far cheaper than the
// page, which decodes the whole pending book and reads one record per lot. "" means the state has no identity.
func (b *SharedAccountBorrow) TimeSeriesProjectionToken(ctx context.Context, request TimeSeriesProjectionRequest) (string, error) {
	var token string
	request.Since = ""
	err := b.Use(func(s *SharedAccount) error {
		return s.Owner.DoLocal(s.Owner.Token(), func(ownerCtx context.Context) error {
			scope, done := JoinedOperationContext(ownerCtx, ctx)
			defer done()
			version := s.AccountStore.Version() // first: a later write only makes the token older than the page
			if version == "" {
				return nil
			}
			snapshot, err := s.AccountStore.Snapshot(scope) // carries the FX rates' effect, which no write records
			if err != nil {
				return err
			}
			body, err := json.Marshal(struct {
				Version  string
				Ready    bool
				Request  TimeSeriesProjectionRequest
				Snapshot ledger.AccountSnapshot
			}{version, s.Ready, request, snapshot})
			if err != nil {
				return err
			}
			sum := sha256.Sum256(body)
			token = hex.EncodeToString(sum[:16])
			return nil
		})
	})
	return token, err
}

var _ TimeSeriesProjectionPort = (*SharedAccountBorrow)(nil)
