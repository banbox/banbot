package entry

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	hubpkg "github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/venue"
)

func TestHubAdditionalRobotRegistrationPreservesAccountBaseline(t *testing.T) {
	ctx := context.Background()
	request, initial := hubConfigFixture()
	registry := &account.AccountRegistry{}
	owner, err := registry.Acquire(request.Account)
	if err != nil {
		t.Fatal(err)
	}
	defer registry.Close()
	paper, err := venue.NewPaperAdapter(initial.PaperCash, initial.PaperFee, initial.PaperSlippage)
	if err != nil {
		t.Fatal(err)
	}
	service, err := account.NewSharedAccount(owner, account.SharedExecutionOptions{Memory: true, Adapter: paper, AuthoritativeSnapshot: true})
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	borrow := service.Borrow()
	defer borrow.Release()
	if err := borrow.RegisterRiskPolicy("hub-v1", initial.Risk); err != nil {
		t.Fatal(err)
	}
	declaration, _ := json.Marshal(newHubHostDeclaration(request, initial, 1))
	if err := borrow.BootstrapRegistered(ctx, initial.Capital, dnum.Zero, time.Now().UnixMilli(), account.RegistrationRecord{Revision: 1, Declaration: declaration}); err != nil {
		t.Fatal(err)
	}
	if err := borrow.RegisterAccountQuotes([]ledger.Instrument{initial.Instruments[0].Instrument}, func(_ context.Context, _ string, now int64) (ledger.VisibleQuote, error) {
		return ledger.VisibleQuote{Bid: dnum.NewFromInt(100), Ask: dnum.NewFromInt(100), AtMS: now, ReceivedMS: now, ValidUntilMS: now + 60000}, nil
	}, func() int64 { return time.Now().UnixMilli() }); err != nil {
		t.Fatal(err)
	}
	if err := borrow.Reconcile("ready", time.Now().UnixMilli()); err != nil {
		t.Fatal(err)
	}
	created := 0
	hub, err := hubpkg.NewHub(func(context.Context, hubpkg.HubAccountRegistration) (hubpkg.HubAccountBinding, error) {
		created++
		return hubpkg.HubAccountBinding{Account: service, Shutdown: func() error { return nil }, RegisterAdditional: hubAdditionalRegistration(t.TempDir(), service)}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer hub.Close()
	directory, err := os.MkdirTemp("", "banhub-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(directory)
	socket := filepath.Join(directory, "hub.sock")
	server, err := hubpkg.ListenHubUnix(socket, hub)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	first, second := hubpkg.NewHubClient(socket), hubpkg.NewHubClient(socket)
	defer first.Close()
	defer second.Close()
	// Both robots use the ordinary full registration RPC.
	request.Configuration, _ = json.Marshal(initial)
	if err := first.Register(ctx, request); err != nil {
		t.Fatal(err)
	}
	additional := initial
	additional.Capital = map[ledger.StrategyID]dnum.Dec{"second": dnum.NewFromInt(200)}
	additional.Risk.StrategyGrossLimits = map[ledger.StrategyID]dnum.Dec{"second": dnum.NewFromInt(500)}
	request.Configuration, _ = json.Marshal(additional)
	if err := second.Register(ctx, request); err != nil {
		t.Fatal(err)
	}
	accepted, err := borrow.Snapshot(ctx)
	if err != nil || !accepted.UnassignedCash.Equal(dnum.NewFromInt(700)) || !accepted.SyntheticStrategyCash["second"].Equal(dnum.NewFromInt(200)) || created != 1 {
		t.Fatal("additional robot did not share original owner", accepted, err, created)
	}
	if err := second.Register(ctx, request); err != nil {
		t.Fatal(err)
	}
	after, _ := borrow.Snapshot(ctx)
	if !reflect.DeepEqual(accepted, after) {
		t.Fatal("registration retry allocated twice")
	}
	for name, mutate := range map[string]func(*HubAccountConfig){
		"account-risk": func(c *HubAccountConfig) { c.Risk.MaxVirtualGross = dnum.NewFromInt(2000) },
		"paper-cash":   func(c *HubAccountConfig) { c.PaperCash = dnum.NewFromInt(2000) },
		"universe": func(c *HubAccountConfig) {
			c.Instruments = slicesCloneHubUnits(c.Instruments)
			c.Instruments[0].Symbol = "ETH/USDT:USDT"
		},
	} {
		t.Run(name, func(t *testing.T) {
			changed := additional
			mutate(&changed)
			request.Configuration, _ = json.Marshal(changed)
			if err := second.Register(ctx, request); err == nil {
				t.Fatal("a Hub that holds the account accepted an account-level change")
			}
		})
	}
}

func slicesCloneHubUnits(units []venue.BanexgInstrument) []venue.BanexgInstrument {
	return append([]venue.BanexgInstrument(nil), units...)
}
