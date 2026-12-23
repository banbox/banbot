package venue

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

const paperJournalStrategy ledger.StrategyID = "execution-paper-venue"

const paperJournalHeadName = "journal-v1"

type paperJournalConfig struct {
	Cash, Fee, Slippage dnum.Dec
	Model               PaperFillModel
}

type paperJournalHead struct {
	Version  int
	Config   paperJournalConfig
	Sequence int64
}

type paperJournal struct {
	// amendable: the venue's cash and costs are changed by registration amendments (AmendWith), so a journal made
	// with other values is not a mismatch: it replays from the configuration it was created with.
	amendable bool
	head      paperJournalHead
	store     *store.Store
	failure   error
}

type paperSubmitOperation struct {
	Intent ledger.OrderIntent
	Client string
	// OrderIntent intentionally excludes this owner-assigned clock from JSON.
	SubmitAtMS int64
}

type paperQuoteOperation struct {
	Instrument string
	Quote      ledger.VisibleQuote
	NowMS      int64
}

type paperMarketOperation struct {
	Instrument string
	State      ledger.MarketState
}

type paperMarkOperation struct {
	Instrument string
	Price      dnum.Dec
}

type paperOperation struct {
	Kind   string
	Mark   *paperMarkOperation   `json:",omitempty"`
	Market *paperMarketOperation `json:",omitempty"`
	Submit *paperSubmitOperation `json:",omitempty"`
	Quote  *paperQuoteOperation  `json:",omitempty"`
	// Quotes is a batch of non-filling quotes (latest per instrument, sorted by
	// instrument id) journaled as one operation of kind "quotes".
	Quotes []paperQuoteOperation `json:",omitempty"`
	Cancel string                `json:",omitempty"`
	Cash   *dnum.Dec             `json:",omitempty"`
	// Amend is an account registration amendment of the simulated venue (AmendWith).
	Amend    *account.PaperAmendment   `json:",omitempty"`
	Option   *store.OptionExpiry       `json:",omitempty"`
	Terminal *store.TerminalSettlement `json:",omitempty"`
	// Liquidity is a fill-size cap (SetLiquidity); Event a ledger event applied to the venue (ApplyBookEvent).
	Liquidity *paperLiquidityOperation `json:",omitempty"`
	Event     *ledger.BookEvent        `json:",omitempty"`
	// BooksPlain: the event also moved holdings without a rule set (see applyBookEventLocked).
	BooksPlain bool `json:",omitempty"`
	Orders     []string
	Proof      [32]byte
}

// NewDurablePaperAdapter opts into a venue journal in the account's own SQLite
// transaction domain. BindStore must complete before the venue can be used.
// Ordinary paper/backtest constructors remain entirely memory-only.
func NewDurablePaperAdapter(cash, fee, slip dnum.Dec, model PaperFillModel) (*PaperAdapter, error) {
	adapter, err := NewPaperAdapterWithFillModel(cash, fee, slip, model)
	if err != nil {
		return nil, err
	}
	adapter.journal = &paperJournal{head: paperJournalHead{Version: 1, Config: paperJournalConfig{cash, fee, slip, model}}}
	return adapter, nil
}

// Amendable lets the venue's cash and costs follow the account's registration amendments (account.SimulatedVenue
// AmendWith): an existing journal replays from the configuration it was created with instead of refusing the values
// this venue was constructed with. Call it before BindStore.
func (a *PaperAdapter) Amendable() *PaperAdapter {
	if a.journal != nil {
		a.journal.amendable = true
	}
	return a
}

func paperJournalOperationName(sequence int64) string {
	return fmt.Sprintf("operation:%020d", sequence)
}

func (a *PaperAdapter) durableReadyLocked() error {
	if a.journal == nil {
		return nil
	}
	if a.journal.failure != nil {
		return a.journal.failure
	}
	if a.journal.store == nil {
		return errors.New("execution: durable paper venue is not bound")
	}
	return nil
}

func (a *PaperAdapter) bindJournalLocked(store *store.Store) error {
	if store == nil || store.Memory != nil {
		return errors.New("execution: durable paper venue requires the account SQLite store")
	}
	if a.journal.store != nil {
		if a.journal.store != store {
			return errors.New("execution: durable paper venue already belongs to another store")
		}
		return a.journal.failure
	}
	ctx := context.Background()
	// Replayed and later intents of rule-derived instruments take their rule sets from the store's
	// bindings (Store.BindInstruments must precede binding the venue when the journal holds such orders).
	a.rebind = store.BoundInstrument
	a.currency = store.Key.SettlementDomain
	body, err := store.StrategyCheckpoint(ctx, paperJournalStrategy, paperJournalHeadName)
	if errors.Is(err, sql.ErrNoRows) {
		snapshot, readErr := store.Snapshot(ctx)
		if readErr != nil {
			return readErr
		}
		if snapshot.Checkpoint != 0 || len(snapshot.Orders) != 0 || len(snapshot.Lots) != 0 || !snapshot.AccountSettledCash.IsZero() {
			return errors.New("execution: existing ledger lacks its paper venue journal; refusing inferred reconstruction")
		}
		body, err = json.Marshal(a.journal.head)
		if err == nil {
			err = store.SaveStrategyCheckpoint(ctx, paperJournalStrategy, paperJournalHeadName, body)
		}
		if err != nil {
			return err
		}
		a.journal.store = store
		return nil
	}
	if err != nil {
		return err
	}
	var head paperJournalHead
	if err := json.Unmarshal(body, &head); err != nil {
		return err
	}
	expected, _ := json.Marshal(a.journal.head.Config)
	actual, _ := json.Marshal(head.Config)
	if head.Version != 1 || head.Sequence < 0 || head.Config.Model != a.journal.head.Config.Model || !a.journal.amendable && string(expected) != string(actual) {
		return errors.New("execution: durable paper venue configuration/version mismatch")
	}
	if head.Sequence == 0 && a.journal.amendable {
		// Nothing was ever journaled: while the ledger has no activity either (its first start failed before the
		// account was bootstrapped) the venue is still being declared, so the head takes the declaration of this
		// start. Once the ledger has activity the declared cash and costs are changed by an amendment only.
		snapshot, readErr := store.Snapshot(ctx)
		if readErr != nil {
			return readErr
		}
		if snapshot.Checkpoint == 0 && len(snapshot.Orders) == 0 && len(snapshot.Lots) == 0 && snapshot.AccountSettledCash.IsZero() {
			head.Config = a.journal.head.Config
			body, err = json.Marshal(head)
			if err == nil {
				err = store.SaveStrategyCheckpoint(ctx, paperJournalStrategy, paperJournalHeadName, body)
			}
			if err != nil {
				return err
			}
		}
	}
	// The journal replays from the configuration it was created with; amendments journaled since move the cash
	// and the costs on from there.
	a.cash, a.fee, a.slip = head.Config.Cash, head.Config.Fee, head.Config.Slippage
	// Replay only venue facts committed before acknowledgement. Ledger positions
	// are deliberately not consulted to synthesize receipts or cost bases.
	for sequence := int64(1); sequence <= head.Sequence; sequence++ {
		body, err := store.StrategyCheckpoint(ctx, paperJournalStrategy, paperJournalOperationName(sequence))
		if err != nil {
			return fmt.Errorf("execution: missing paper venue operation %d: %w", sequence, err)
		}
		var operation paperOperation
		if err := json.Unmarshal(body, &operation); err != nil {
			return err
		}
		if err := a.replayPaperOperationLocked(ctx, operation); err != nil {
			return fmt.Errorf("execution: replay paper venue operation %d: %w", sequence, err)
		}
		proof, err := a.paperProofLocked(operation.Orders)
		if err != nil || proof != operation.Proof {
			return errors.New("execution: paper venue replay diverged from its committed proof")
		}
	}
	a.journal.head = head
	a.journal.store = store
	return nil
}

func (a *PaperAdapter) replayPaperOperationLocked(ctx context.Context, operation paperOperation) error {
	switch operation.Kind {
	case "submit":
		if operation.Submit == nil {
			return errors.New("execution: paper submit journal payload missing")
		}
		intent := operation.Submit.Intent
		intent.SubmitAtMS = operation.Submit.SubmitAtMS
		_, err := a.submitLocked(ctx, intent, operation.Submit.Client)
		return err
	case "quote":
		if operation.Quote == nil {
			return errors.New("execution: paper quote journal payload missing")
		}
		_, err := a.advanceQuoteLocked(ctx, operation.Quote.Instrument, operation.Quote.Quote, operation.Quote.NowMS)
		return err
	case "quotes":
		if len(operation.Quotes) == 0 {
			return errors.New("execution: paper quotes journal payload missing")
		}
		for _, q := range operation.Quotes {
			ids, err := a.advanceQuoteLocked(ctx, q.Instrument, q.Quote, q.NowMS)
			if err != nil {
				return err
			}
			if len(ids) != 0 {
				return errors.New("execution: paper quotes batch unexpectedly filled orders")
			}
		}
		return nil
	case "cancel":
		_, err := a.cancelLocked(ctx, operation.Cancel)
		return err
	case "mark":
		if operation.Mark == nil {
			return errors.New("execution: paper mark journal payload missing")
		}
		a.markLocked(operation.Mark.Instrument, operation.Mark.Price)
		return nil
	case "market":
		if operation.Market == nil {
			return errors.New("execution: paper market state journal payload missing")
		}
		a.setMarketLocked(operation.Market.Instrument, operation.Market.State)
		return nil
	case "amend":
		if operation.Amend == nil {
			return errors.New("execution: paper amendment journal payload missing")
		}
		a.applyAmendLocked(*operation.Amend)
		return nil
	case "cash":
		if operation.Cash == nil {
			return errors.New("execution: paper cash journal payload missing")
		}
		a.cash = a.cash.Add(*operation.Cash)
		return nil
	case "liquidity":
		if operation.Liquidity == nil {
			return errors.New("execution: paper liquidity journal payload missing")
		}
		a.setLiquidityLocked(operation.Liquidity.Instrument, operation.Liquidity.Steps)
		return nil
	case "event":
		if operation.Event == nil {
			return errors.New("execution: paper event journal payload missing")
		}
		return a.applyBookEventLocked(*operation.Event, operation.BooksPlain)
	case "option":
		if operation.Option == nil {
			return errors.New("execution: paper option journal payload missing")
		}
		if err := operation.Option.Validate(); err != nil {
			return err
		}
		if err := a.validateOptionExpiryLocked(*operation.Option); err != nil {
			return err
		}
		a.applyOptionExpiryLocked(*operation.Option)
		return nil
	case "terminal":
		if operation.Terminal == nil {
			return errors.New("execution: paper settlement journal payload missing")
		}
		if err := operation.Terminal.Validate(); err != nil {
			return err
		}
		if err := a.validateTerminalSettlementLocked(*operation.Terminal); err != nil {
			return err
		}
		_, err := a.applyTerminalSettlementLocked(*operation.Terminal)
		return err
	default:
		return errors.New("execution: unknown paper venue journal operation")
	}
}

func (a *PaperAdapter) touchedPaperOrders(operation paperOperation) []string {
	var ids []string
	switch operation.Kind {
	case "submit":
		ids = append(ids, operation.Submit.Intent.ID)
	case "cancel":
		ids = append(ids, strings.TrimPrefix(operation.Cancel, "paper:"))
	case "quote":
		for id, order := range a.pending {
			if order.intent.Instrument.ID == operation.Quote.Instrument {
				ids = append(ids, id)
			}
		}
	case "quotes":
		instruments := make(map[string]bool, len(operation.Quotes))
		for _, q := range operation.Quotes {
			instruments[q.Instrument] = true
		}
		for id, order := range a.pending {
			if instruments[order.intent.Instrument.ID] {
				ids = append(ids, id)
			}
		}
	}
	sort.Strings(ids)
	return ids
}

// The proof covers financial state and touched receipts, not a full historical
// snapshot written after success. Old orders remain in the append-only journal.
func (a *PaperAdapter) paperProofLocked(ids []string) ([32]byte, error) {
	type position struct {
		Steps      int64
		Basis      dnum.Dec
		Instrument ledger.Instrument
	}
	type totals struct {
		Slippage, Turnover dnum.Dec
		Fills              int
	}
	proof := struct {
		Cash                                dnum.Dec
		Fills                               int
		LastFill                            ledger.FillReport
		LastSourceAt                        int64
		Positions                           map[string]position
		Totals                              map[ledger.StrategyID]totals
		Quotes                              map[string]ledger.VisibleQuote
		Orders                              map[string]*archivedPaperOrder
		OptionExpiries, TerminalSettlements map[string]string
		OrderCount, ClientCount             int
		// state of rule-bound instruments; absent for a venue that never held one
		Detail    map[string]ledger.Position   `json:",omitempty"`
		Days      map[string]int32             `json:",omitempty"`
		Recv      map[string]ledger.Receivable `json:",omitempty"`
		Liquidity map[string]int64             `json:",omitempty"`
		CashFx    map[string]dnum.Dec          `json:",omitempty"`
		Events    int                          `json:",omitempty"`
	}{Detail: a.detail, Days: a.days, Recv: a.recv, Liquidity: a.liquidity, CashFx: a.cashFx, Events: len(a.events), Cash: a.cash, Fills: a.fills, LastFill: a.lastFill, LastSourceAt: a.lastSourceAt, Positions: map[string]position{}, Totals: map[ledger.StrategyID]totals{}, Quotes: a.quotes, Orders: map[string]*archivedPaperOrder{}, OptionExpiries: a.optionExpiries, TerminalSettlements: a.terminalSettlements, OrderCount: len(a.orders), ClientCount: len(a.clients)}
	for id, p := range a.positions {
		proof.Positions[id] = position{p.steps, p.costBasis, p.instrument}
	}
	for id, t := range a.totals {
		proof.Totals[id] = totals{t.slippage, t.turnover, t.fills}
	}
	for _, id := range ids {
		if order := a.orders[id]; order != nil {
			proof.Orders[id] = &archivedPaperOrder{order.intent, order.client, order.result}
		} else {
			proof.Orders[id] = nil
		}
	}
	body, err := json.Marshal(proof)
	return sha256.Sum256(body), err
}

type paperUndo struct {
	cash, fee, slip                     dnum.Dec
	fills                               int
	lastFill                            ledger.FillReport
	lastSource                          int64
	positions                           map[string]paperPosition
	totals                              map[ledger.StrategyID]paperTotals
	quotes                              map[string]ledger.VisibleQuote
	orders                              map[string]*paperOrder
	pending                             map[string]*paperOrder
	optionExpiries, terminalSettlements map[string]string
	client, oldClient                   string
	clientExisted                       bool
	detail                              map[string]ledger.Position
	days                                map[string]int32
	recv                                map[string]ledger.Receivable
	liquidity                           map[string]int64
	cashFx                              map[string]dnum.Dec
	events                              map[string]string
}

func (a *PaperAdapter) paperUndoLocked(operation paperOperation) paperUndo {
	undo := paperUndo{cash: a.cash, fee: a.fee, slip: a.slip, fills: a.fills, lastFill: a.lastFill, lastSource: a.lastSourceAt, positions: clonePaperMap(a.positions), totals: clonePaperMap(a.totals), quotes: clonePaperMap(a.quotes), orders: map[string]*paperOrder{}, pending: clonePaperMap(a.pending), optionExpiries: clonePaperMap(a.optionExpiries), terminalSettlements: clonePaperMap(a.terminalSettlements),
		detail: clonePaperMap(a.detail), days: a.days, recv: a.recv, liquidity: a.liquidity, cashFx: clonePaperMap(a.cashFx), events: a.events}
	for _, id := range operation.Orders {
		if order := a.orders[id]; order != nil {
			copy := *order
			undo.orders[id] = &copy
			if undo.pending[id] != nil {
				undo.pending[id] = &copy
			}
		} else {
			undo.orders[id] = nil
		}
	}
	if operation.Submit != nil {
		undo.client = operation.Submit.Client
		undo.oldClient, undo.clientExisted = a.clients[undo.client]
	}
	return undo
}

func clonePaperMap[K comparable, V any](input map[K]V) map[K]V {
	if input == nil {
		return nil
	}
	output := make(map[K]V, len(input))
	for key, value := range input {
		output[key] = value
	}
	return output
}

func (u paperUndo) restore(a *PaperAdapter) {
	a.cash, a.fee, a.slip, a.fills, a.lastFill, a.lastSourceAt = u.cash, u.fee, u.slip, u.fills, u.lastFill, u.lastSource
	a.positions, a.totals, a.quotes, a.pending = u.positions, u.totals, u.quotes, u.pending
	a.optionExpiries, a.terminalSettlements = u.optionExpiries, u.terminalSettlements
	a.detail, a.days, a.recv, a.liquidity, a.cashFx, a.events = u.detail, u.days, u.recv, u.liquidity, u.cashFx, u.events
	for id, order := range u.orders {
		if order == nil {
			delete(a.orders, id)
		} else {
			a.orders[id] = order
		}
	}
	if u.client != "" {
		if u.clientExisted {
			a.clients[u.client] = u.oldClient
		} else {
			delete(a.clients, u.client)
		}
	}
}

// mutatePaperLocked owns the outer transaction, including any account posting
// made by funding or settlement callbacks. Receipt publication follows commit.
func (a *PaperAdapter) mutatePaperLocked(ctx context.Context, operation paperOperation, mutate func(context.Context) error) error {
	if a.journal == nil {
		return mutate(ctx)
	}
	if err := a.durableReadyLocked(); err != nil {
		return err
	}
	if _, nested := ctx.Value(store.StoreTxContextKey{}).(store.ScopedStoreTx); nested {
		return errors.New("execution: durable paper mutation must own its commit boundary")
	}
	// Non-filling quotes deferred by AdvanceQuote are journaled first, as one
	// batch, so every later operation replays on exactly the quote state it saw.
	if err := a.flushDeferredQuotesLocked(ctx); err != nil {
		return err
	}
	return a.commitPaperLocked(ctx, operation, mutate)
}

// flushDeferredQuotesLocked journals the deferred quotes as one "quotes"
// operation. Memory already holds them, so the mutate step is a no-op and the
// proof covers the post-batch state, which replay reproduces by applying the
// batch in order. Intermediate quotes per instrument are superseded: accepted
// quotes are monotone in (AtMS, ReceivedMS), so the latest passes the staleness
// check against the last journaled quote, its validity depends only on its own
// recorded nowMS, and the pending set is unchanged since (any other operation
// flushes first), so no skipped quote could have filled anything. A crash before
// the flush only loses quote freshness, which the next live quote restores. On
// failure the quotes stay deferred unless the head shows the batch committed.
func (a *PaperAdapter) flushDeferredQuotesLocked(ctx context.Context) error {
	if len(a.deferredQuotes) == 0 {
		return nil
	}
	batch := make([]paperQuoteOperation, 0, len(a.deferredQuotes))
	for _, q := range a.deferredQuotes {
		batch = append(batch, q)
	}
	sort.Slice(batch, func(i, j int) bool { return batch[i].Instrument < batch[j].Instrument })
	before := a.journal.head.Sequence
	err := a.commitPaperLocked(ctx, paperOperation{Kind: "quotes", Quotes: batch}, func(context.Context) error { return nil })
	if err == nil || a.journal.head.Sequence != before {
		a.deferredQuotes = nil
	}
	return err
}

func (a *PaperAdapter) commitPaperLocked(ctx context.Context, operation paperOperation, mutate func(context.Context) error) error {
	if a.journal.head.Sequence == math.MaxInt64 {
		return errors.New("execution: paper journal sequence exhausted")
	}
	operation.Orders = a.touchedPaperOrders(operation)
	undo := a.paperUndoLocked(operation)
	next := a.journal.head
	next.Sequence++
	var operationBody []byte
	err := a.journal.store.Atomically(ctx, func(txCtx context.Context) error {
		if err := mutate(txCtx); err != nil {
			return err
		}
		var err error
		operation.Proof, err = a.paperProofLocked(operation.Orders)
		if err != nil {
			return err
		}
		operationBody, err = json.Marshal(operation)
		if err != nil {
			return err
		}
		if err := a.journal.store.SaveStrategyCheckpoint(txCtx, paperJournalStrategy, paperJournalOperationName(next.Sequence), operationBody); err != nil {
			return err
		}
		headBody, err := json.Marshal(next)
		if err != nil {
			return err
		}
		return a.journal.store.SaveStrategyCheckpoint(txCtx, paperJournalStrategy, paperJournalHeadName, headBody)
	})
	if err == nil {
		a.journal.head = next
		return nil
	}
	// A commit error is not proof of absence. Re-read the authoritative head
	// before rolling back volatile state, or fail closed until restart/replay.
	checkCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()
	body, readErr := a.journal.store.StrategyCheckpoint(checkCtx, paperJournalStrategy, paperJournalHeadName)
	var head paperJournalHead
	if readErr == nil {
		readErr = json.Unmarshal(body, &head)
	}
	if readErr == nil && head.Sequence == a.journal.head.Sequence {
		undo.restore(a)
		return err
	}
	if readErr == nil && head.Sequence == next.Sequence {
		committed, checkErr := a.journal.store.StrategyCheckpoint(checkCtx, paperJournalStrategy, paperJournalOperationName(next.Sequence))
		if checkErr == nil && string(committed) == string(operationBody) {
			a.journal.head = next
			return err
		}
		readErr = errors.Join(checkErr, errors.New("execution: uncertain paper journal commit identity"))
	}
	undo.restore(a)
	a.journal.failure = errors.Join(err, readErr, errors.New("execution: paper journal requires restart and replay"))
	return a.journal.failure
}
