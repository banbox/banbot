package entry

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/venue"
)

func hostManifestRequest(request hub.HubAccountRegistration, c HubAccountConfig) hub.HubAccountRegistration {
	request.Configuration, _ = json.Marshal(c)
	return request
}

func TestHubHostDeclarationIsCredentialFreePrivateAndFailsClosed(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	request, c := hubConfigFixture()
	request.Env = core.RunEnvProd
	request.Account.VenueSessionIdentity = "example/linear/prod"
	c.PaperCash = dnum.Zero
	c.Credential = &config.AccountConfig{Venue: "example", Prod: &config.ApiSecretConfig{APIKey: "private-key", APISecret: "private-secret"}}
	request = hostManifestRequest(request, c)
	if file, err := loadHubHostDeclaration(ctx, root, request, c); err != nil || file != nil {
		t.Fatal("a new account has no declaration file", file, err)
	}
	if err := writeHubHostDeclaration(root, request, newHubHostDeclaration(request, c, 1)); err != nil {
		t.Fatal(err)
	}
	file, err := loadHubHostDeclaration(ctx, root, request, c)
	if err != nil || file == nil || file.Revision != 1 {
		t.Fatal(file, err)
	}
	path := filepath.Join(hubAccountDirectory(root, request.Account), hubHostManifestName)
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{"Credential", "private-key", "private-secret", "APISecret"} {
		if strings.Contains(string(body), secret) {
			t.Fatal("credential persisted", secret)
		}
	}
	if info, _ := os.Stat(path); info.Mode().Perm() != 0600 {
		t.Fatal("declaration is not private", info.Mode())
	}
	if err := os.Chmod(path, 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := loadHubHostDeclaration(ctx, root, request, c); err == nil {
		t.Fatal("publicly readable declaration accepted")
	}
	if err := os.Chmod(path, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, append(body, []byte(` {}`)...), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadHubHostDeclaration(ctx, root, request, c); err == nil {
		t.Fatal("corrupt declaration accepted")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	renamed := path + ".saved"
	if err := os.WriteFile(renamed, body, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(renamed, path); err != nil {
		t.Fatal(err)
	}
	if _, err := loadHubHostDeclaration(ctx, root, request, c); err == nil {
		t.Fatal("symlink declaration accepted")
	}
}

// A ledger that has capital but neither a registration record nor a declaration file has an owner nobody can name:
// the host refuses to infer one from the first robot that connects.
func TestHubHostRefusesLedgerWithCapitalAndNoDeclaration(t *testing.T) {
	ctx := context.Background()
	f := newHubRegFixture(t)
	request, initial := hubConfigFixture()
	service, closeAccount := f.openLedger(request, initial)
	if err := service.Borrow().BootstrapCapital(ctx, initial.Capital, 1); err != nil { // the way an older build did
		t.Fatal(err)
	}
	closeAccount()
	if _, err := f.start(ctx, initial); err == nil || !strings.Contains(err.Error(), "no initial host declaration") {
		t.Fatal("existing owner inferred", err)
	}
	if _, err := os.Stat(filepath.Join(hubAccountDirectory(f.root, request.Account), hubHostManifestName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("failed start minted initial ownership", err)
	}
}

// A ledger created before the registration record existed is adopted from its declaration file once.
func TestHubHostAdoptsLegacyLedgerFromItsDeclarationFile(t *testing.T) {
	ctx := context.Background()
	f := newHubRegFixture(t)
	request, initial := hubConfigFixture()
	service, closeAccount := f.openLedger(request, initial)
	if err := service.Borrow().BootstrapCapital(ctx, initial.Capital, 1); err != nil {
		t.Fatal(err)
	}
	closeAccount()
	legacy := newHubHostDeclaration(request, initial, 0)
	if err := writeHubHostDeclaration(f.root, request, legacy); err != nil {
		t.Fatal(err)
	}
	bound, err := f.start(ctx, initial)
	if err != nil {
		t.Fatal(err)
	}
	defer bound.Shutdown()
	if record := f.record(bound); record == nil || record.Revision != 1 {
		t.Fatal("legacy ledger not adopted", record)
	}
}

// One host owns an account at a time: a second start on the same account directory fails on the ledger lock before it
// touches the declaration the first one registered.
func TestHubHostSecondHostNeverReplacesTheDeclaration(t *testing.T) {
	ctx := context.Background()
	f := newHubRegFixture(t)
	request, first := hubConfigFixture()
	bound, err := f.start(ctx, first)
	if err != nil {
		t.Fatal(err)
	}
	defer bound.Shutdown()
	path := filepath.Join(hubAccountDirectory(f.root, request.Account), hubHostManifestName)
	before, _ := os.ReadFile(path)
	second := first
	second.PaperCash = dnum.NewFromInt(2000)
	if _, err := f.start(ctx, second); err == nil {
		t.Fatal("a second host took the account")
	}
	after, _ := os.ReadFile(path)
	if string(before) != string(after) {
		t.Fatal("a refused host replaced the registered declaration")
	}
}

func TestHubHostManifestRestartSecondRobotRetainsOfflineInitialProtection(t *testing.T) {
	ctx := context.Background()
	f := newHubRegFixture(t)
	request, initial := hubConfigFixture()
	eth := initial.Instruments[0]
	eth.Symbol = "ETH/USDT:USDT"
	eth.Instrument.ID = "ETH"
	initial.Instruments = append(initial.Instruments, eth)
	f.prices = map[string]dnum.Dec{"BTC": dnum.NewFromInt(100), "ETH": dnum.NewFromInt(100)}
	first, err := f.start(ctx, initial)
	if err != nil {
		t.Fatal(err)
	}
	borrow := first.Account.Borrow()
	command := account.PendingCommand{ID: "initial-entry", Strategy: "s", Lot: "offline-initial", Action: account.PendingCreate, Create: &account.PendingCreateSpec{Instrument: "ETH", Side: ledger.Buy, QuantitySteps: 10, Protections: []ledger.PositionProtection{{Kind: ledger.StopLossProtection, Level: dnum.NewFromInt(90)}}}}
	if _, err := borrow.ApplyPendingCommand(ctx, command, 10); err != nil {
		t.Fatal(err)
	}
	before, err := borrow.Snapshot(ctx)
	if err != nil || len(before.Lots) != 1 {
		t.Fatal("initial strategy not filled", before, err)
	}
	second := initial
	second.Instruments = initial.Instruments[:1]
	second.Capital = map[ledger.StrategyID]dnum.Dec{"second": dnum.NewFromInt(200)}
	second.Risk.StrategyGrossLimits = map[ledger.StrategyID]dnum.Dec{"second": dnum.NewFromInt(500)}
	secondRequest := hostManifestRequest(request, second)
	if err := first.RegisterAdditional(ctx, secondRequest); err != nil {
		t.Fatal(err)
	}
	accepted, err := borrow.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	borrow.Release()
	if err := first.Shutdown(); err != nil {
		t.Fatal(err)
	}
	feeds := newHubFeedHost()
	restarted, err := feeds.factory(f.factory(), f.root)(ctx, secondRequest)
	if err != nil {
		t.Fatal("B-first restart failed to restore offline A", err)
	}
	defer restarted.Shutdown()
	recovered := restarted.Account.Borrow()
	defer recovered.Release()
	snapshot, err := recovered.Snapshot(ctx)
	if err != nil || !snapshot.UnassignedCash.Equal(accepted.UnassignedCash) || !snapshot.SyntheticStrategyCash["s"].Equal(accepted.SyntheticStrategyCash["s"]) || !snapshot.SyntheticStrategyCash["second"].Equal(accepted.SyntheticStrategyCash["second"]) {
		t.Fatal("B-first restart reallocated initial or contributor capital", snapshot, err)
	}
	if len(feeds.registrations[request.Account].Instruments) != 2 {
		t.Fatal("B-first restart lost offline A public-feed universe")
	}
	book, err := recovered.PendingOrders(ctx)
	if err != nil || len(book) != 1 || book[0].Order.Strategy != "s" || len(book[0].Specs) != 1 {
		t.Fatal("offline initial protection not recovered", book, err)
	}
	f.prices["ETH"] = dnum.NewFromInt(89)
	if err := recovered.AdvancePendingExecution(ctx, 20); err != nil {
		t.Fatal("offline initial stop did not advance", err)
	}
	final, err := recovered.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, lot := range final.Lots {
		if lot.Strategy == "s" && lot.SignedSteps != 0 {
			t.Fatal("offline A stop lost after B-first restart", final)
		}
	}
	if err := restarted.RegisterAdditional(ctx, hostManifestRequest(request, initial)); err != nil {
		t.Fatal("initial A could not reconnect after B-first restart", err)
	}
}

func TestHubHostManifestNewContributorFirstRequestAfterRestart(t *testing.T) {
	ctx := context.Background()
	f := newHubRegFixture(t)
	request, initial := hubConfigFixture()
	first, err := f.start(ctx, initial)
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Shutdown(); err != nil {
		t.Fatal(err)
	}
	newcomer := initial
	newcomer.Capital = map[ledger.StrategyID]dnum.Dec{"new-robot": dnum.NewFromInt(200)}
	newcomer.Risk.StrategyGrossLimits = map[ledger.StrategyID]dnum.Dec{"new-robot": dnum.NewFromInt(500)}
	incoming := hostManifestRequest(request, newcomer)
	restored, err := f.factory()(ctx, incoming)
	if err != nil {
		t.Fatal("new contributor first reconnect must not become bootstrap owner", err)
	}
	defer restored.Shutdown()
	borrow := restored.Account.Borrow()
	defer borrow.Release()
	snapshot, err := borrow.Snapshot(ctx)
	if err != nil || !snapshot.UnassignedCash.Equal(dnum.NewFromInt(700)) || !snapshot.SyntheticStrategyCash["s"].Equal(dnum.NewFromInt(100)) || !snapshot.SyntheticStrategyCash["new-robot"].Equal(dnum.NewFromInt(200)) {
		t.Fatal("first reconnect lost bootstrap allocation or skipped contributor admission", snapshot, err)
	}
	if err := restored.RegisterAdditional(ctx, incoming); err != nil {
		t.Fatal(err)
	}
	retry, err := borrow.Snapshot(ctx)
	if err != nil || !retry.UnassignedCash.Equal(snapshot.UnassignedCash) || !retry.SyntheticStrategyCash["new-robot"].Equal(snapshot.SyntheticStrategyCash["new-robot"]) {
		t.Fatal("new contributor first-request retry reallocated cash", retry, err)
	}
}

// compile-time use of the venue package in this file's fixtures
var _ = venue.PaperBidAsk
