package hub

import (
	"context"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

// The settle-event transport types (errors, SettlePort, RemoteSettle) live in execution/account so the business
// layer can deliver settle events without importing the hub; these are the hub-side names.
type (
	SettleProtocolError = account.SettleProtocolError
	SettlePort          = account.SettlePort
	RemoteSettle        = account.RemoteSettle
)

const SettleDeliveryTimeout = account.SettleDeliveryTimeout

var (
	ErrSettleProtocol    = account.ErrSettleProtocol
	ErrSettleUnsupported = account.ErrSettleUnsupported
)

var (
	_ SettlePort              = (*HubClient)(nil)
	_ SettlePort              = (*LocalHubPort)(nil)
	_ account.MarketStatePort = (*HubClient)(nil)
	_ account.MarketStatePort = (*LocalHubPort)(nil)
)

// SettleEnvelope is the settle-event message. Sender names the delivering process for diagnostics only: it is
// never part of the event identity, so any number of senders deliver the same event once.
type SettleEnvelope struct {
	Version int
	Sender  string
	Event   ledger.BookEvent
}

// MarketStateEnvelope is the market-state message: the price band, status and session of one instrument that
// the account's paper venue guards its fills by. The Hub applies it to a simulated venue and ignores it for a
// real one.
type MarketStateEnvelope struct {
	Version    int
	Instrument string
	State      ledger.MarketState
}

// SettleStateReply is the ledger's persisted settlement schedule with the protocol version of the Hub.
type SettleStateReply struct {
	Version int
	State   store.SettleState
}

func settleVersionError(version int) error {
	if version != account.SettleProtocolVersion {
		return &SettleProtocolError{Client: version, Hub: account.SettleProtocolVersion}
	}
	return nil
}

// ApplySettleEvent is the Hub end of `/v1/settle-event`.
func (h *Hub) ApplySettleEvent(ctx context.Context, key ledger.AccountKey, envelope SettleEnvelope) (account.SettleOutcome, error) {
	if err := settleVersionError(envelope.Version); err != nil {
		return account.SettleOutcome{}, err
	}
	var out account.SettleOutcome
	err := h.Use(ctx, key, func(account *account.SharedAccountBorrow) error {
		var err error
		out, err = account.ApplySettle(ctx, envelope.Sender, envelope.Event)
		return err
	})
	return out, err
}

// SettleState is the Hub end of `/v1/settle-state`.
func (h *Hub) SettleState(ctx context.Context, key ledger.AccountKey, version int) (store.SettleState, error) {
	if err := settleVersionError(version); err != nil {
		return store.SettleState{}, err
	}
	var state store.SettleState
	err := h.Use(ctx, key, func(account *account.SharedAccountBorrow) error {
		var err error
		state, err = account.SettleState(ctx)
		return err
	})
	return state, err
}

// SettleStatus is the Hub end of `/v1/settle-status`.
func (h *Hub) SettleStatus(ctx context.Context, key ledger.AccountKey) (account.SettleStatus, error) {
	var status account.SettleStatus
	err := h.Use(ctx, key, func(account *account.SharedAccountBorrow) error {
		status = account.SettleStatus()
		return nil
	})
	return status, err
}

// SetMarketState is the Hub end of `/v1/settle-market`.
func (h *Hub) SetMarketState(ctx context.Context, key ledger.AccountKey, envelope MarketStateEnvelope) error {
	if err := settleVersionError(envelope.Version); err != nil {
		return err
	}
	return h.Use(ctx, key, func(account *account.SharedAccountBorrow) error {
		return account.SetMarketState(ctx, envelope.Instrument, envelope.State)
	})
}
