package entry

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/orm"
	runtimepkg "github.com/banbox/banbot/runtime"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
)

// multiAccountYAML is the live time-series run of two accounts with the dashboard enabled on one port.
func multiAccountYAML(port int) string {
	body := strings.ReplaceAll(timeSeriesExecutionYAML(), "USDT", "USD")
	body = strings.Replace(body, "accounts: {default: {}}", "accounts: {alpha: {wallet_amounts: {USD: 500}}, beta: {wallet_amounts: {USD: 500}}}", 1)
	// every account keeps its own ledger (the default path is keyed by account)
	body = strings.Replace(body, "  store: ledger.db\n  sender_lease_dir: leases\n", "", 1)
	return body + fmt.Sprintf(`api_server:
  enable: true
  bind_ip: 127.0.0.1
  port: %d
  jwt_secret_key: multi-entry-secret
  users:
    - {user: ops, pwd: ops-pwd, acc_roles: {alpha: admin, beta: read}}
    - {user: guest, pwd: guest-pwd, acc_roles: {beta: read}}
`, port)
}

// Two accounts of one live run, started by the launcher the way a robot run starts them: both robots attach to the
// one dashboard server of the session, the port is bound once, every account answers for its own runtime, a login
// is confined to its grants, and the server stops with the last robot.
func TestLiveRunServesTwoAccountsFromOneDashboard(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	listener.Close()
	dir := t.TempDir()
	spec, specErr := config.LoadSpec(&config.LoadOptions{NoDefault: true, DataDir: dir, ConfigData: multiAccountYAML(port)}, false)
	if specErr != nil {
		t.Fatal(specErr)
	}
	configs, buildErr := buildTimeSeriesLiveConfigs(spec)
	if buildErr != nil || len(configs) != 2 {
		t.Fatalf("configs = %v, err = %v", configs, buildErr)
	}
	snapshot, snapshotErr := spec.ForRuntime()
	if snapshotErr != nil {
		t.Fatal(snapshotErr)
	}
	storage, _ := factorKlineStorageFixture(t, time.Now().UnixMilli()/60000*60000)
	exchange := &liveEntryExchange{trades: make(chan *banexg.MyTrade), cash: 1000}
	ctx, cancel := context.WithCancel(context.Background())
	session := &explicitEntrySession{process: runtimepkg.NewProcess(), runSpec: spec, ctx: ctx, cancel: cancel, live: fakeSoleVenue(exchange),
		hooks: LaunchHooks{Verify: skipAccountVerify}, storage: storage, netDisable: true, dashAccounts: []string{"alpha", "beta"}}
	t.Cleanup(session.close)

	release := make(chan struct{})
	var ready sync.WaitGroup
	ready.Add(2)
	errDone := errors.New("multi-account dashboard checked")
	results := make(chan error, 2)
	for _, name := range []string{"alpha", "beta"} {
		c := configs[name]
		c.Execution.StorePath = filepath.Join(dir, name, "ledger.db")
		c.Execution.SenderLeaseDir = filepath.Join(dir, name, "leases")
		key := ledger.AccountKey{VenueSessionIdentity: dir, Account: name, SettlementDomain: "USD"}
		unit := c.Execution.Instruments[1]
		symbol := &orm.Instrument{ID: 1, Symbol: unit.ID, Scope: "entrytest", Kind: orm.KindPerp}
		bridge := &biz.SharedOrderBridgeConfig{
			Version: "v1", IntentTTLMS: 60000,
			Instruments: map[string]ledger.Instrument{unit.ID: unit},
			Strategies:  map[string]biz.SharedStrategyBinding{"ts-fixture": {ID: "current", MaxNotional: dnum.NewFromInt(100)}},
			Risk:        ledger.PortfolioRisk{MarginRate: c.Execution.MarginRate, MaxAccountMargin: c.Execution.MaxAccountMargin, MaxVirtualGross: c.Execution.MaxVirtualGross, StrategyGrossLimits: map[ledger.StrategyID]dnum.Dec{"current": c.Execution.StrategyGrossLimit}},
		}
		binding := FactorLiveBinding{
			Account: key, Transport: &liveEntryTransport{key: key}, Symbols: map[int32]*orm.Instrument{1: symbol}, BootstrapCapital: true,
			VerifyFunding: func(context.Context, string) (string, error) { return "verified-required-stream", nil },
			TS: &FactorTSLiveBinding{
				Bridge: bridge, capital: map[ledger.StrategyID]dnum.Dec{"current": dnum.NewFromInt(1000)},
				Jobs:          []*strat.StratJob{{Account: name, Ins: symbol, TimeFrame: "event", Strat: &strat.TradeStrat{Spec: strat.Spec{Name: "ts-fixture"}}}},
				Subscriptions: []*series.DataSub{{Source: "startup-fixture", Ins: symbol, TimeFrame: "event"}},
			},
		}
		go func() {
			results <- session.runTimeSeriesExecutionAccount(ctx, snapshot, c, binding, func(context.Context, *runtimepkg.LiveShell) error {
				ready.Done()
				<-release
				return errDone
			})
		}()
	}
	waited := make(chan struct{})
	go func() { ready.Wait(); close(waited) }()
	select {
	case <-waited:
	case err := <-results:
		t.Fatalf("a robot ended before both were up: %v", err)
	case <-time.After(60 * time.Second):
		t.Fatal("the robots never reached their startup callbacks")
	}

	base := fmt.Sprintf("http://127.0.0.1:%d", port)
	do := func(method, path, token, account string, body any) (int, map[string]any) {
		t.Helper()
		var reader io.Reader
		if body != nil {
			raw, _ := json.Marshal(body)
			reader = bytes.NewReader(raw)
		}
		req, _ := http.NewRequest(method, base+path, reader)
		req.Header.Set("Content-Type", "application/json")
		if token != "" {
			req.Header.Set("X-Authorization", "Bearer "+token)
		}
		if account != "" {
			req.Header.Set("X-Account", account)
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		raw, _ := io.ReadAll(res.Body)
		out := map[string]any{}
		_ = json.Unmarshal(raw, &out)
		return res.StatusCode, out
	}
	login := func(user string) (string, map[string]any) {
		t.Helper()
		code, out := do(http.MethodPost, "/api/login", "", "", map[string]string{"username": user, "password": user + "-pwd"})
		if code != http.StatusOK {
			t.Fatalf("login %s = %d %v", user, code, out)
		}
		accounts, _ := out["accounts"].(map[string]any)
		return out["token"].(string), accounts
	}
	ops, opsAccounts := login("ops")
	if len(opsAccounts) != 2 || opsAccounts["alpha"] != "admin" || opsAccounts["beta"] != "read" {
		t.Fatalf("ops grants = %v", opsAccounts)
	}
	guest, guestAccounts := login("guest")
	if len(guestAccounts) != 1 || guestAccounts["beta"] != "read" {
		t.Fatalf("guest grants = %v", guestAccounts)
	}
	// every account answers for its own runtime: its ledger account is the one named in the request
	for _, name := range []string{"alpha", "beta"} {
		code, status := do(http.MethodGet, "/api/bot/exec_status", ops, name, nil)
		if code != http.StatusOK || status["mode"] != "embedded" {
			t.Fatalf("exec_status %s = %d %v", name, code, status)
		}
		code, info := do(http.MethodGet, "/api/bot/bot_info", ops, name, nil)
		if code != http.StatusOK {
			t.Fatalf("bot_info %s = %d %v", name, code, info)
		}
	}
	if code, _ := do(http.MethodGet, "/api/bot/exec_status", guest, "alpha", nil); code != http.StatusForbidden {
		t.Fatalf("guest on alpha = %d", code)
	}
	if code, _ := do(http.MethodGet, "/api/bot/exec_status", guest, "beta", nil); code != http.StatusOK {
		t.Fatalf("guest on beta = %d", code)
	}
	if code, _ := do(http.MethodGet, "/api/bot/exec_status", ops, "gamma", nil); code != http.StatusForbidden {
		t.Fatalf("unknown account = %d", code)
	}

	close(release)
	for range 2 {
		select {
		case err := <-results:
			if !errors.Is(err, errDone) {
				t.Fatalf("robot result = %v", err)
			}
		case <-time.After(60 * time.Second):
			t.Fatal("the robots did not shut down")
		}
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		conn, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), 100*time.Millisecond)
		if err != nil {
			break
		}
		conn.Close()
		if time.Now().After(deadline) {
			t.Fatal("the dashboard still listens after every robot stopped")
		}
		time.Sleep(50 * time.Millisecond)
	}
}
