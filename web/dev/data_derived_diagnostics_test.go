package dev

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/derive"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
	exgutils "github.com/banbox/banexg/utils"
	"github.com/gofiber/fiber/v2"
)

const derivedDiagnosticPath = "/api/dev/data_derived_diagnostics"

func derivedDiagnosticFixture(t *testing.T) (*DevServer, *fiber.App, *orm.ExSymbol) {
	t.Helper()
	symbol := &orm.ExSymbol{ID: 41, Exchange: "binance", Market: "linear", Symbol: "ETH/USDT:USDT"}
	symbols := orm.NewSymbolStateWithIdentity(symbol.Exchange, symbol.Market)
	symbols.AllowExtraMarkets("spot")
	if err := symbols.SetExSymbols([]*orm.ExSymbol{symbol,
		{ID: 42, Exchange: "binance", Market: "spot", Symbol: "BTC/USDT"},
	}); err != nil {
		t.Fatal(err)
	}
	s := &DevServer{Data: &data.RuntimeDeps{ExchangeName: symbol.Exchange, MarketType: symbol.Market, Symbols: symbols,
		Config: config.NewSnapshotWithDirs(&config.Config{StakeCurrency: []string{"USDT"}}, t.TempDir(), ""),
	}, runtimeFor: func(context.Context, string, string) (*data.RuntimeDeps, func(), *errs.Error) {
		t.Error("diagnostics attempted to create a data runtime")
		return nil, nil, nil
	}}
	app := fiber.New(fiber.Config{ReadBufferSize: 2 * maxDerivedDiagnosticQuery})
	app.Get(derivedDiagnosticPath, s.getDataDerivedDiagnostics)
	return s, app, symbol
}

func requestDerivedDiagnostic(t *testing.T, app *fiber.App, query string, status int) *http.Response {
	t.Helper()
	res, err := app.Test(httptest.NewRequest(http.MethodGet, derivedDiagnosticPath+"?"+query, nil))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = res.Body.Close() })
	if res.StatusCode != status || res.Header.Get("Cache-Control") != "no-store" {
		t.Fatalf("status = %d, cache control = %q, want %d and no-store", res.StatusCode, res.Header.Get("Cache-Control"), status)
	}
	return res
}

func decodeDerivedDiagnostic(t *testing.T, res *http.Response) derivedDiagnosticResult {
	t.Helper()
	var out struct{ Data derivedDiagnosticResult }
	if err := json.NewDecoder(res.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	return out.Data
}

func TestDerivedDiagnosticsRuntimeParity(t *testing.T) {
	s, app, symbol := derivedDiagnosticFixture(t)
	spec := derive.Spec{TimeFrame: "1h", Fill: derive.FillSkip, MaxWaitMS: 50,
		Legs:    map[string]derive.Leg{"spot": {Symbol: "BTC/USDT", Market: "spot", Field: "custom"}},
		Outputs: []derive.Output{{Name: "spread", Expr: "zscore(ma(_cur_.close-spot,4),8)"}, {Name: "smoothed", Expr: "ma(spread,3)"}}}
	raw := `{"timeframe":"1h","fill":"skip","max_wait_ms":50,"legs":{"spot":{"symbol":"BTC/USDT","market":"spot","field":"custom"}},"outputs":[{"name":"spread","expr":"zscore(ma(_cur_.close-spot,4),8)"},{"name":"smoothed","expr":"ma(spread,3)"}]}`
	query := url.Values{"spec": {raw}, "job_symbol": {symbol.Symbol}, "warmup_bars": {"10"}}
	got := decodeDerivedDiagnostic(t, requestDerivedDiagnostic(t, app, query.Encode(), http.StatusOK))
	state := strat.NewStateWithRuntime(nil, nil, s.Data.Config.View(), s.Data.Symbols, nil)
	job := strat.NewInspectionJob(nil, nil, symbol, spec.TimeFrame, "", func(string) {})
	job.BindRuntimeState(state, nil, nil)
	sub := strat.NewDeriveSub(&spec)
	sub.WarmupNum = 10
	bound, legs, err := job.ExpandDerivedSub(sub)
	if err != nil {
		t.Fatal(err)
	}
	stream := bound.Derived.(*strat.DerivedSubscription)
	canonical, err := derive.Canonical(&spec)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != "bound" || got.Source != orm.SeriesSourceDerived || got.Timeframe != spec.TimeFrame ||
		got.DeclarationID != canonical || got.DeclarationSID != sub.ExSymbol.ID || got.StreamID != stream.ID || got.StreamSID != stream.Stream.SID {
		t.Fatalf("unexpected diagnostic identity: %+v", got)
	}
	if got.Alignment == nil || *got.Alignment != (derivedDiagnosticAlignment{Mode: "closed_bar_timestamp", Fill: "skip", MaxWaitMS: 50, LiveWaitMS: 50}) {
		t.Fatalf("alignment = %+v", got.Alignment)
	}
	if got.Warmup == nil || *got.Warmup != (derivedDiagnosticWarmup{RequestedBars: 10, LookbackBars: 15, MaxWindowBars: 8, SourceBars: legs[0].WarmupNum}) {
		t.Fatalf("warmup = %+v", got.Warmup)
	}
	if len(got.SourceLegs) != len(legs) {
		t.Fatalf("source legs = %+v", got.SourceLegs)
	}
	for i, leg := range got.SourceLegs {
		want := legs[i]
		if leg.Source != want.Source || leg.SID != want.ExSymbol.ID || leg.Exchange != want.ExSymbol.Exchange ||
			leg.Market != want.ExSymbol.Market || leg.Symbol != want.ExSymbol.Symbol || !slices.Equal(leg.Fields, want.Fields) {
			t.Fatalf("source leg %d = %+v, runtime = %+v", i, leg, want)
		}
	}
}

func TestDerivedDiagnosticsCapabilitiesAndUnbound(t *testing.T) {
	s, app, _ := derivedDiagnosticFixture(t)
	got := decodeDerivedDiagnostic(t, requestDerivedDiagnostic(t, app, "", http.StatusOK))
	if got.Status != "capabilities" || !slices.Equal(got.InputModes, []string{"expression", "spec"}) || !strings.Contains(got.Limitation, "internal inspect-data-plan") {
		t.Fatalf("capabilities = %+v", got)
	}
	for _, query := range []string{
		"expression=UNKNOWN.close&timeframe=1m",
		"expression=_cur_.close&timeframe=1m&job_symbol=BTC%2FUSDT",
		"spec=" + url.QueryEscape(`{"timeframe":"1m","legs":{"leg":{"symbol":"ETH/USDT:USDT","exchange":"other"}},"outputs":[{"name":"value","expr":"leg"}]}`),
	} {
		got = decodeDerivedDiagnostic(t, requestDerivedDiagnostic(t, app, query, http.StatusOK))
		if got.Status != "compiled" || got.BindingError == "" || got.StreamID != "" || got.StreamSID != 0 || got.DeclarationSID >= 0 ||
			len(got.SourceLegs) != 1 || got.SourceLegs[0].SID != 0 || got.Alignment.Fill != "ffill" || got.Alignment.LiveWaitMS != core.DelayBatchMS {
			t.Fatalf("unbound result = %+v", got)
		}
	}
	if s.Data.Symbols.SymbolCount() != 2 {
		t.Fatal("diagnostics mutated the symbol catalog")
	}
}

func TestDerivedDiagnosticsRejectsUnsafeInputs(t *testing.T) {
	_, app, _ := derivedDiagnosticFixture(t)
	for name, query := range map[string]string{
		"path traversal":       "path=../../config.yml",
		"config injection":     "config_yaml=secret",
		"strategy execution":   "strategy=arbitrary",
		"runtime override":     "exchange=other",
		"duplicate query key":  "expression=A.close&expression=B.close&timeframe=1m",
		"malformed encoding":   "expression=%FF&timeframe=%ZZ",
		"invalid expression":   "expression=unknown_fn%28BTC%29&timeframe=1m",
		"event frequency":      "expression=BTC.close&timeframe=event",
		"timeframe overflow":   "expression=A.close&timeframe=9223372036854775807d",
		"warmup overflow":      "expression=A.close&timeframe=1m&warmup_bars=" + strconv.Itoa(int(^uint(0)>>1)),
		"unknown spec key":     "spec=" + url.QueryEscape(`{"config_path":"../../config.yml"}`),
		"mixed modes":          "expression=A.close&timeframe=1m&spec=%7B%7D",
		"missing outputs":      "spec=" + url.QueryEscape(`{"timeframe":"1m"}`),
		"multiple JSON values": "spec=" + url.QueryEscape(`{} {}`),
	} {
		t.Run(name, func(t *testing.T) { requestDerivedDiagnostic(t, app, query, http.StatusBadRequest) })
	}
	requestDerivedDiagnostic(t, app, "expression="+strings.Repeat("x", maxDerivedDiagnosticQuery), http.StatusRequestURITooLong)
	res, err := app.Test(httptest.NewRequest(http.MethodGet, derivedDiagnosticPath, strings.NewReader(`{"config_path":"config.yml"}`)))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusBadRequest {
		t.Fatalf("status for GET request with body = %d", res.StatusCode)
	}
}

func TestDerivedDiagnosticsDoesNotRegisterRequestTimeframe(t *testing.T) {
	_, app, symbol := derivedDiagnosticFixture(t)
	before := exgutils.SecsToTF(60)
	for _, timeframe := range []string{"1m", "+0000001m"} {
		query := url.Values{"expression": {"_cur_.close"}, "timeframe": {timeframe}, "job_symbol": {symbol.Symbol}}
		got := decodeDerivedDiagnostic(t, requestDerivedDiagnostic(t, app, query.Encode(), http.StatusOK))
		if got.Status != "bound" || got.Timeframe != timeframe {
			t.Fatalf("preview for %q = %+v", timeframe, got)
		}
	}
	if after := exgutils.SecsToTF(60); after != before {
		t.Fatalf("timeframe cache changed from %q to %q", before, after)
	}
}
