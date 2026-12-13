package venue

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// A create whose outcome is unknown (network / timeout: banexg.CodeExecutionUnknown) is sent exactly once. The
// order stays unknown and is reconciled by its client order id: found at the venue, or not found. Neither path
// creates a second order.
func TestBanexgExecutionUnknownIsReconciledByClientIDNotResent(t *testing.T) {
	for _, found := range []bool{true, false} {
		t.Run(fmt.Sprintf("found=%v", found), func(t *testing.T) {
			s, h, exchange, _, config := banexgFixture(t)
			adapter, err := NewBanexgAdapter(context.Background(), exchange, config)
			if err != nil {
				t.Fatal(err)
			}
			owner := &account.OwnerExecutor{Store: s, Handle: h, Token: h.Token(), Adapter: adapter}
			intent := planOrder(t, s, "unknown", 1, ledger.Buy, ledger.EntryIntent, map[string]int64{"strategy": 10})
			if err := s.PrepareOrder(context.Background(), intent, 10); err != nil {
				t.Fatal(err)
			}
			var symbol, side string
			var amount float64
			exchange.create = func(sym, _, sd string, amt, _ float64, params map[string]any) (*banexg.Order, *errs.Error) {
				symbol, side, amount = sym, sd, amt
				if params[banexg.ParamRetry] != 0 {
					t.Errorf("a trading request must not be retried by the SDK: retry=%v", params[banexg.ParamRetry])
				}
				return nil, errs.NewMsg(errs.CodeExecutionUnknown, "connection reset after the request was written")
			}
			if err := owner.Send(intent.ID, 11); err == nil {
				t.Fatal("an unknown outcome was accepted")
			}
			stored, _ := s.Order(context.Background(), intent.ID)
			if stored.State != ledger.OrderUnknown || exchange.creates != 1 {
				t.Fatalf("state=%s creates=%d", stored.State, exchange.creates)
			}
			queries := 0
			exchange.query = func(_, id string, params map[string]any) (*banexg.Order, *errs.Error) {
				queries++
				if id != "" || params[banexg.ParamClientOrderId] != stored.ClientID {
					t.Errorf("reconciliation must look the order up by its client id: id=%q client=%v", id, params[banexg.ParamClientOrderId])
				}
				if !found {
					return nil, errs.NewMsg(errs.CodeOrderNotFound, "no such order")
				}
				return &banexg.Order{ID: "venue-1", ClientOrderID: stored.ClientID, Symbol: symbol, Side: side, Amount: amount, Status: banexg.OdStatusOpen, Timestamp: 12}, nil
			}
			result, queryErr := adapter.Query(context.Background(), stored.ClientID, "")
			if queries != 1 {
				t.Fatalf("queries = %d", queries)
			}
			if found && (queryErr != nil || !result.Found || result.Receipt.ExchangeID != "venue-1") {
				t.Fatalf("the order the venue holds was not found by client id: %+v %v", result, queryErr)
			}
			if !found && result.Found {
				t.Fatalf("an absent order was reported found: %+v", result)
			}
			// recovery reads the venue, it never sends the request again
			_ = owner.Recover(intent.ID)
			if exchange.creates != 1 {
				t.Fatalf("an unknown outcome was resent: creates = %d", exchange.creates)
			}
		})
	}
}

type unknownWriteExchange struct {
	banexg.Venue
	creates, edits int
	retries        []any
}

func (e *unknownWriteExchange) CreateOrder(_, _, _ string, _, _ float64, p map[string]any) (*banexg.Order, *errs.Error) {
	e.creates++
	e.retries = append(e.retries, p[banexg.ParamRetry])
	return nil, errs.NewMsg(errs.CodeExecutionUnknown, "timeout")
}

func (e *unknownWriteExchange) EditOrder(_, _, _ string, _, _ float64, p map[string]any) (*banexg.Order, *errs.Error) {
	e.edits++
	e.retries = append(e.retries, p[banexg.ParamRetry])
	return nil, errs.NewMsg(errs.CodeExecutionUnknown, "timeout")
}

// The fenced sender sends a create / edit once whatever retry count the caller asks for, and returns the typed
// unknown outcome unchanged so the caller reconciles by client order id.
func TestFencedExchangeNeverResendsATradingRequest(t *testing.T) {
	key := testIntent(ledger.Buy).Account
	sender, registry := fencedSenderForTest(t, key, t.TempDir())
	defer registry.Close()
	defer sender.Close()
	raw := &unknownWriteExchange{}
	e, err := NewFencedExchange(context.Background(), raw, key.Account, map[string]*FencedSender{key.Account: sender})
	if err != nil {
		t.Fatal(err)
	}
	params := map[string]any{banexg.ParamRetry: 3, banexg.ParamClientOrderId: "c1"}
	if _, sdkErr := e.CreateOrder("BTC", "market", "buy", 1, 0, params); sdkErr == nil || sdkErr.Code != errs.CodeExecutionUnknown {
		t.Fatalf("create: %v", sdkErr)
	}
	if _, sdkErr := e.EditOrder("BTC", "id", "buy", 1, 1, params); sdkErr == nil || sdkErr.Code != errs.CodeExecutionUnknown {
		t.Fatalf("edit: %v", sdkErr)
	}
	if raw.creates != 1 || raw.edits != 1 || raw.retries[0] != 0 || raw.retries[1] != 0 || params[banexg.ParamRetry] != 3 {
		t.Fatalf("creates=%d edits=%d retries=%v caller params=%v", raw.creates, raw.edits, raw.retries, params)
	}
	// a venue session whose default account trades elsewhere requires the account to be named
	scoped, err := NewFencedExchange(context.Background(), raw, "", map[string]*FencedSender{key.Account: sender})
	if err != nil {
		t.Fatal(err)
	}
	if _, sdkErr := scoped.CreateOrder("BTC", "market", "buy", 1, 0, nil); sdkErr == nil || sdkErr.Code != errs.CodeParamInvalid || raw.creates != 1 {
		t.Fatalf("a write without an account reached the venue: %v creates=%d", sdkErr, raw.creates)
	}
	if _, sdkErr := scoped.CreateOrder("BTC", "market", "buy", 1, 0, map[string]any{banexg.ParamAccount: "elsewhere"}); sdkErr == nil || sdkErr.Code != errs.CodeParamInvalid || raw.creates != 1 {
		t.Fatalf("an account of another broker wrote here: %v", sdkErr)
	}
}

// An order-entry rejection by the instrument's rules or the ledger crosses the Hub RPC as its stable code and is
// rebuilt as a typed error on the robot side; inside the owner it isolates the refused entry instead of freezing
// the account.
func TestOrderRejectionTravelsAsTypedCode(t *testing.T) {
	for _, code := range []string{rule.BelowLot.String(), rule.LimitUp.String(), rule.NotSellable.String(), rule.NoShort.String(), ledger.RejectSessionClosed, ledger.RejectInsufficientFunds, ledger.RejectPriceOffTick} {
		raised := fmt.Errorf("prepare: %w", &ledger.OrderRejection{Instrument: "600000", Code: code})
		got, ok := account.RejectionCode(raised)
		if !ok || got != code || !account.IsRejectionCode(code) {
			t.Fatalf("%s is not a reportable rejection: %q %v", code, got, ok)
		}
		if wire := hub.HubRejectionCode(raised, true); wire != code {
			t.Fatalf("%s crossed the RPC as %q", code, wire)
		}
		rebuilt := (&hub.HubFault{Rejected: code}).Err()
		var order *ledger.OrderRejection
		if !errors.As(rebuilt, &order) || order.Code != code || !errors.Is(rebuilt, &ledger.OrderRejection{Code: code}) {
			t.Fatalf("%s was not rebuilt as a typed order rejection: %v", code, rebuilt)
		}
		if again, ok := account.RejectionCode(rebuilt); !ok || again != code {
			t.Fatalf("%s lost its code on the robot side: %q", code, again)
		}
		isolated, scope, ok := account.IsolatedCode(raised)
		if !ok || isolated != code || scope.Instrument != "600000" {
			t.Fatalf("%s freezes the account instead of isolating the entry: %q %+v %v", code, isolated, scope, ok)
		}
	}
	// a code outside the closed set never crosses as a rejection
	unknown := &ledger.OrderRejection{Instrument: "X", Code: "free text"}
	if _, ok := account.RejectionCode(unknown); ok || hub.HubRejectionCode(unknown, true) != "" {
		t.Fatal("an arbitrary string was reported as a rejection code")
	}
	if _, _, ok := account.IsolatedCode(unknown); ok {
		t.Fatal("an unknown rejection was isolated")
	}
	// owner refusals keep their own typed form
	if rebuilt := (&hub.HubFault{Rejected: ledger.RejectRiskLimit}).Err(); !errors.Is(rebuilt, &ledger.RejectedError{Code: ledger.RejectRiskLimit}) || errors.As(rebuilt, new(*ledger.OrderRejection)) {
		t.Fatalf("owner refusal changed shape: %v", rebuilt)
	}
}

func (e *unknownWriteExchange) CancelOrder(string, string, map[string]any) (*banexg.Order, *errs.Error) {
	return nil, errs.NewMsg(errs.CodeExecutionUnknown, "timeout")
}
