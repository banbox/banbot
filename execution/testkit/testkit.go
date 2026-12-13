package testkit

import (
	"context"

	"github.com/banbox/banexg"
	"time"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/execution/venue"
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

func NewMemoryStoreWithHistory(key ledger.AccountKey, path string) (*Store, error) {
	return store.NewMemoryStoreWithHistory(key, path)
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
	return hub.NewEmbeddedHub(parent, service, tick)
}

func NewMemoryStore(key ledger.AccountKey) (*Store, error) { return store.NewMemoryStore(key) }

func NewLocalHubPort(h *Hub) *LocalHubPort { return hub.NewLocalHubPort(h) }

func ListenHubUnix(path string, h *Hub) (*HubServer, error) { return hub.ListenHubUnix(path, h) }

func NewBanexgAdapter(ctx context.Context, exchange banexg.BanExchange, config BanexgAdapterConfig) (*BanexgAdapter, error) {
	return venue.NewBanexgAdapter(ctx, exchange, config)
}
