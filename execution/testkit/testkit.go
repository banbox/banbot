package testkit

import (
	"context"

	"time"

	"github.com/banbox/banexg"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/execution/venue"
	"github.com/banbox/banbot/market/calendar"
)

type (
	Store                  = store.Store
	PaperAdapter           = venue.PaperAdapter
	BanexgInstrument       = venue.BanexgInstrument
	SettleHost             = venue.SettleHost
	Hub                    = hub.Hub
	HubClient              = hub.HubClient
	EmbeddedHub            = hub.EmbeddedHub
	ReplayHub              = hub.ReplayHub
	HubAccountRegistration = hub.HubAccountRegistration
	HubAccountBinding      = hub.HubAccountBinding
	LocalHubPort           = hub.LocalHubPort
	HubServer              = hub.HubServer
	BanexgAdapter          = venue.BanexgAdapter
	BanexgAdapterConfig    = venue.BanexgAdapterConfig
	BanexgExecutionProof   = venue.BanexgExecutionProof
)

const MemoryOnly = store.MemoryOnly

func NewPaperAdapter(cash, fee, slip dnum.Dec) (*PaperAdapter, error) {
	return venue.NewPaperAdapter(cash, fee, slip)
}

func NewSettleHost(units []BanexgInstrument, calendars func(id string) (*calendar.Calendar, bool), paper *PaperAdapter, apply func(ledger.BookEvent) error) *SettleHost {
	return venue.NewSettleHost(units, calendars, paper, apply)
}

func OpenStore(path string, key ledger.AccountKey) (*Store, error) {
	return store.OpenStore(path, key)
}

func NewHub(factory func(context.Context, HubAccountRegistration) (HubAccountBinding, error)) (*Hub, error) {
	return hub.NewHub(factory)
}

func NewHubClient(socketPath string) *HubClient { return hub.NewHubClient(socketPath) }

func NewReplayHub(parent context.Context, service *account.SharedAccount, clock func() int64) (*ReplayHub, error) {
	return hub.NewReplayHub(parent, service, clock)
}

func NewEmbeddedHub(parent context.Context, service *account.SharedAccount, tick time.Duration) (*EmbeddedHub, error) {
	return hub.NewEmbeddedHub(parent, "prod", service, tick)
}

// NewEmbeddedHubEnv is NewEmbeddedHub for a Hub account of env ("prod" or "test").
func NewEmbeddedHubEnv(parent context.Context, env string, service *account.SharedAccount, tick time.Duration) (*EmbeddedHub, error) {
	return hub.NewEmbeddedHub(parent, env, service, tick)
}

func NewLocalHubPort(h *Hub) *LocalHubPort { return hub.NewLocalHubPort(h) }

func ListenHubUnix(path string, h *Hub) (*HubServer, error) { return hub.ListenHubUnix(path, h) }

func NewBanexgAdapter(ctx context.Context, exchange banexg.Venue, config BanexgAdapterConfig) (*BanexgAdapter, error) {
	return venue.NewBanexgAdapter(ctx, exchange, config)
}

// RecordCancelAttempt leaves the durable trace of a cancel whose answer was never recorded. It writes under the
// account owner's admission like every production event writer: a commit beside it can land between the snapshot and
// the events a running robot reads for its projection, which stops that robot.
func RecordCancelAttempt(ctx context.Context, borrow *account.SharedAccountBorrow, orderID string) error {
	return borrow.Use(func(s *account.SharedAccount) error {
		return s.Owner.DoLocal(s.Owner.Token(), func(context.Context) error {
			return s.AccountStore.Commit(ctx, func(tx *store.StoreTxn) error {
				return s.AccountStore.RecordOrderAttempt(tx, ledger.OrderAttempt{OrderID: orderID, Number: 2, Kind: ledger.CancelAttempt,
					Generation: 1, AtMS: 1, Phase: ledger.AttemptStarted, Result: string(ledger.OrderCancelPending)})
			})
		})
	})
}
