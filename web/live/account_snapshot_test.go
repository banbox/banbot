package live

import (
	"context"
	"encoding/json"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/testkit"
	"github.com/banbox/banbot/web/live/common"
	"github.com/gofiber/fiber/v2"
)

type snapshotCash struct {
	Currency   string   `json:"currency"`
	Total      float64  `json:"total"`
	Free       float64  `json:"free"`
	Frozen     float64  `json:"frozen"`
	Unsettled  float64  `json:"unsettled"`
	Margin     *float64 `json:"margin"`
	Unrealized *float64 `json:"unrealized"`
	Rate       *float64 `json:"rate"`
	TotalBase  *float64 `json:"total_base"`
}

type snapshotBody struct {
	SchemaVersion      int            `json:"schema_version"`
	Account            string         `json:"account"`
	Source             string         `json:"source"`
	PositionsAvailable bool           `json:"positions_available"`
	BucketsKnown       bool           `json:"buckets_known"`
	Base               string         `json:"base"`
	Cash               []snapshotCash `json:"cash"`
	Positions          []any          `json:"positions"`
	Equity             *float64       `json:"equity"`
	MissingRates       []string       `json:"missing_rates"`
}

type balanceBody struct {
	SchemaVersion int              `json:"schema_version"`
	Items         []map[string]any `json:"items"`
	Total         float64          `json:"total"`
}

func getJSON(t *testing.T, app *fiber.App, path string, into any) {
	t.Helper()
	code, body := doReq(t, app, http.MethodGet, path, "")
	if code != 200 || json.Unmarshal([]byte(body), into) != nil {
		t.Fatalf("GET %s = %d: %s", path, code, body)
	}
}

// A simulated account answers /account_snapshot and /balance from its ledger, one row per currency; a currency
// without a conversion rate is not valued (null rate, total_fiat 0), never 1 or 0 silently.
func TestSimulatedAccountSnapshotAndBalance(t *testing.T) {
	deps := testHandlerDeps(t)
	deps.DefaultAccount = "acc"
	deps.Config = config.NewSpec(&config.Config{Accounts: deps.AccountConfigs(), BaseCurrency: "USDT",
		WalletAmounts: map[string]float64{"USDT": 1000, "EUR": 200}})
	biz.InitFakeWallets(deps)
	app := fiber.New()
	RegisterBotAPI(app, deps)

	var snap snapshotBody
	getJSON(t, app, "/account_snapshot", &snap)
	if snap.Source != "ledger" || !snap.PositionsAvailable || snap.Base != "USDT" || len(snap.Cash) != 2 ||
		snap.Cash[0].Currency != "EUR" || snap.Cash[1].Currency != "USDT" || snap.Positions == nil || len(snap.Positions) != 0 {
		t.Fatalf("snapshot = %+v", snap)
	}
	if snap.SchemaVersion != common.SchemaAccountSnapshot {
		t.Fatalf("account_snapshot schema_version = %d", snap.SchemaVersion)
	}
	eur, usdt := snap.Cash[0], snap.Cash[1]
	if eur.Total != 200 || eur.Free != 200 || eur.Rate != nil || eur.TotalBase != nil || usdt.Total != 1000 ||
		usdt.Rate == nil || *usdt.Rate != 1 || usdt.Margin == nil || *usdt.Margin != 0 {
		t.Fatalf("cash rows = %+v %+v", eur, usdt)
	}
	if snap.Equity != nil || len(snap.MissingRates) != 1 || snap.MissingRates[0] != "EUR/USDT" {
		t.Fatalf("equity must be unavailable while EUR has no rate: %+v", snap)
	}

	var bal balanceBody
	getJSON(t, app, "/balance", &bal)
	if bal.SchemaVersion != common.SchemaBalance {
		t.Fatalf("balance schema_version = %d", bal.SchemaVersion)
	}
	if len(bal.Items) != 2 || bal.Items[0]["symbol"] != "EUR" || bal.Items[0]["total"] != 200.0 || bal.Items[0]["total_fiat"] != 0.0 ||
		bal.Items[1]["symbol"] != "USDT" || bal.Items[1]["free"] != 1000.0 || bal.Items[1]["total_fiat"] != 1000.0 {
		t.Fatalf("balance items = %+v", bal.Items)
	}
}

// The embedded execution account answers with its stored ledger's cash, and /balance lists the same
// per-currency rows with the account equity as total.
func TestExecutionAccountSnapshotAndBalance(t *testing.T) {
	for _, hubMode := range []bool{false, true} {
		name := "embedded"
		if hubMode {
			name = "hub"
		}
		t.Run(name, func(t *testing.T) { testExecutionAccountSnapshot(t, hubMode) })
	}
}

func testExecutionAccountSnapshot(t *testing.T, hubMode bool) {
	ctx := context.Background()
	deps := testHandlerDeps(t)
	deps.DefaultAccount = "acc"
	now := time.Now().UnixMilli()
	deps.Clock.SetTimeMS(now)
	key := ledger.AccountKey{VenueSessionIdentity: "snapshot", Account: "acc", SettlementDomain: "USDT"}
	registry := &account.AccountRegistry{}
	owner, err := registry.Acquire(key)
	if err != nil {
		t.Fatal(err)
	}
	paper, err := testkit.NewPaperAdapter(dnum.NewFromInt(1000), dnum.Zero, dnum.Zero)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	service, err := account.NewSharedAccount(owner, account.SharedExecutionOptions{
		StorePath: filepath.Join(dir, "ledger.db"), SenderLeaseDir: dir, Adapter: paper, AuthoritativeSnapshot: true,
		FX: ledger.FXTable{"EUR/USDT": dnum.RequireFromString("1.1")}})
	if err != nil {
		t.Fatal(err)
	}
	borrow := service.Borrow()
	t.Cleanup(func() { borrow.Release(); registry.Close(); _ = service.Close() })
	if err := borrow.BootstrapCapital(ctx, map[ledger.StrategyID]dnum.Dec{"s1": dnum.NewFromInt(300)}, now-100); err != nil {
		t.Fatal(err)
	}
	if err := borrow.CashEvent(ledger.CashEvent{ID: "eur", Kind: ledger.ExternalCashChange, Currency: "EUR",
		AccountDelta: dnum.NewFromInt(50), Postings: []ledger.CashPosting{{Amount: dnum.NewFromInt(50)}}, AtMS: now - 90}); err != nil {
		t.Fatal(err)
	}
	if hubMode {
		hub, err := testkit.NewHub(func(context.Context, testkit.HubAccountRegistration) (testkit.HubAccountBinding, error) {
			return testkit.HubAccountBinding{Account: service, Shutdown: func() error { return nil }}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = hub.Close() })
		if err := hub.Register(ctx, testkit.HubAccountRegistration{Account: key, Env: "prod", Configuration: json.RawMessage(`{}`)}); err != nil {
			t.Fatal(err)
		}
		deps.HubOrderBridge = &biz.HubOrderBridgeConfig{Account: key, Client: testkit.NewLocalHubPort(hub)}
	} else {
		deps.SharedExecution = borrow
	}
	app := fiber.New()
	RegisterBotAPI(app, deps)

	var snap snapshotBody
	getJSON(t, app, "/account_snapshot", &snap)
	wantSource := "execution"
	if hubMode {
		wantSource = "hub"
	}
	if snap.Source != wantSource || snap.BucketsKnown == hubMode || !snap.PositionsAvailable || snap.Base != "USDT" || len(snap.Cash) != 2 ||
		snap.Cash[0].Currency != "EUR" || snap.Cash[0].Total != 50 || snap.Cash[1].Currency != "USDT" || snap.Cash[1].Total != 1000 ||
		snap.Cash[1].Free != 1000 || snap.Positions == nil {
		t.Fatalf("snapshot = %+v", snap)
	}
	if hubMode {
		// a Hub snapshot carries no FX rates: foreign cash is listed, not valued
		if snap.Cash[0].Currency != "EUR" || snap.Cash[0].Total != 50 || snap.Cash[0].Rate != nil || snap.Cash[0].TotalBase != nil {
			t.Fatalf("hub cash = %+v", snap.Cash)
		}
		return
	}
	if snap.Cash[0].TotalBase == nil || *snap.Cash[0].TotalBase < 54.99 || *snap.Cash[0].TotalBase > 55.01 {
		t.Fatalf("EUR in USDT = %v", snap.Cash[0].TotalBase)
	}
	if snap.Equity == nil || *snap.Equity < 1054.99 || *snap.Equity > 1055.01 {
		t.Fatalf("equity = %v", snap.Equity)
	}
	var bal balanceBody
	getJSON(t, app, "/balance", &bal)
	if bal.SchemaVersion != common.SchemaBalance {
		t.Fatalf("balance schema_version = %d", bal.SchemaVersion)
	}
	if len(bal.Items) != 2 || bal.Items[0]["symbol"] != "EUR" || bal.Items[1]["symbol"] != "USDT" || bal.Items[1]["total"] != 1000.0 ||
		bal.Items[1]["frozen"] != 0.0 || bal.Total < 1054.99 || bal.Total > 1055.01 {
		t.Fatalf("balance = %+v", bal)
	}
}
