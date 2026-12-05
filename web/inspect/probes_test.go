package inspect

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
)

const probeNowMS = int64(1_800_000_000_000)

const healthyProbeStatus = `{
	"health":{"market":{"state":"normal"},"reconciliation":{"state":"normal"}},
	"risk_frozen":false,"last_loss_stop":null,"strategy_jobs":[],"orders":[]
}`

func TestProbeCollectFindings(t *testing.T) {
	at := time.UnixMilli(probeNowMS).Add(20 * time.Second)
	status := fmt.Sprintf(`{
		"health":{"market":{"state":"stalled"},"reconciliation":{"state":"normal"}},
		"risk_frozen":true,"last_loss_stop":{"paused_until_ms":%d},
		"strategy_jobs":[
			{"state":"stalled","last_bar_ms":%d,"expected_bar_ms":%d},
			{"state":"unknown","last_bar_ms":0,"expected_bar_ms":0},
			{"state":"normal","last_bar_ms":%d,"expected_bar_ms":%d}
		],
		"orders":[
			{"state":"Prepared","observed_at_ms":%d},
			{"state":"Sending","observed_at_ms":%d},
			{"state":"Unknown","observed_at_ms":%d},
			{"state":"CancelPending","observed_at_ms":%d},
			{"state":"CancelPending"},
			{"state":"Acknowledged","observed_at_ms":%d},
			{"state":"Partial","observed_at_ms":%d},
			{"state":"Partial","observed_at_ms":%d},
			{"state":"Filled"},{"state":"Canceled"},{"state":"Rejected"}
		]
	}`, at.UnixMilli()+1, probeNowMS-120_000, probeNowMS-60_000,
		probeNowMS, probeNowMS+60_000, at.UnixMilli()-60_000, at.UnixMilli()-60_001,
		at.UnixMilli()-59_999, at.UnixMilli()-90_000, at.UnixMilli()-90_000,
		at.UnixMilli()-90_000, at.UnixMilli()+1)
	end := probeNowMS - 60_000
	start := end - 3*60_000
	node := newProbeTestTarget(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/bot/exec_status":
			fmt.Fprint(w, status)
		case "/api/bot/remote_audit":
			if r.URL.RawQuery != "limit=1" {
				t.Errorf("audit query = %q", r.URL.RawQuery)
			}
			fmt.Fprint(w, `{"dropped":7,"records":[{"actor":"private audit actor"}]}`)
		case "/api/bot/log":
			if r.URL.RawQuery != "limit=4096" {
				t.Errorf("log query = %q", r.URL.RawQuery)
			}
			fmt.Fprint(w, `{"code":400,"msg":"no log file"}`)
		case "/api/bot/kline/series":
			want := fmt.Sprintf("end=%d&fields=close&limit=3&sid=42&source=kline&start=%d&timeframe=1m", end, start)
			if r.URL.RawQuery != want {
				t.Errorf("series query = %q, want %q", r.URL.RawQuery, want)
			}
			fmt.Fprintf(w, `{"data":[{"TimeMS":%d,"Closed":true},{"TimeMS":%d},{"TimeMS":%d},{"TimeMS":%d},{"TimeMS":%d},{"TimeMS":%d,"Closed":false}]}`,
				start+120_000, end, start, start, start+60_001, start+60_000)
		default:
			t.Errorf("unexpected route %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	node.Series = []SeriesCheck{{SID: 42, Timeframe: "1m", Period: time.Minute, Bars: 3, Lag: 30 * time.Second}}
	report := node.collect(context.Background(), at, time.Minute, 10)
	if report.Node != node.ID || report.Account != node.Account || !report.SnapshotAt.Equal(at) {
		t.Fatalf("report identity = %+v", report)
	}
	assertProbeCounts(t, report.Findings, map[string]int{
		"market_stale": 1, "strategy_stalled": 1, "reconciliation": 1, "circuit_breaker": 1,
		"order_pending": 5, "audit_dropped": 7, "log_unhealthy": 1, "data_gap": 1,
	})
	assertProbeCounts(t, report.Unavailable, map[string]int{"strategy_stalled": 1, "order_pending": 2})
}

func TestProbeCollectHealthy(t *testing.T) {
	at := time.UnixMilli(probeNowMS)
	node := newProbeTestTarget(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/bot/exec_status":
			status := strings.Replace(healthyProbeStatus, `"last_loss_stop":null`,
				fmt.Sprintf(`"last_loss_stop":{"paused_until_ms":%d}`, probeNowMS), 1)
			fmt.Fprint(w, status)
		case "/api/bot/remote_audit":
			fmt.Fprint(w, `{"dropped":0}`)
		case "/api/bot/log":
			fmt.Fprint(w, `{"start":0,"data":"private log ERROR: no log file"}`)
		case "/api/bot/kline/series":
			if err := json.NewEncoder(w).Encode(struct {
				Data []*orm.DataSeries `json:"data"`
			}{Data: []*orm.DataSeries{
				{Source: "kline", Sid: 42, TimeFrame: "1m", TimeMS: probeNowMS - 120_000, EndMS: probeNowMS - 60_000, Closed: true, Values: map[string]any{"close": 42.5}},
				{Source: "kline", Sid: 42, TimeFrame: "1m", TimeMS: probeNowMS - 60_000, EndMS: probeNowMS, Closed: true, Values: map[string]any{"close": 43.5}},
			}}); err != nil {
				t.Errorf("encode stored series: %v", err)
			}
		default:
			t.Errorf("unexpected route %s", r.URL.Path)
		}
	}))
	node.Series = []SeriesCheck{{SID: 42, Timeframe: "1m", Period: time.Minute, Bars: 2}}
	if _, err := diskFreePercent(t.TempDir()); err == nil {
		node.DiskPath = t.TempDir()
	}
	report := node.collect(context.Background(), at, time.Minute, 0)
	if len(report.Findings) != 0 || len(report.Unavailable) != 0 {
		t.Fatalf("healthy report = %+v", report)
	}
}

func TestProbeCollectUnavailable(t *testing.T) {
	node := newProbeTestTarget(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/bot/exec_status":
			fmt.Fprint(w, `{"health":{"market":{"state":"unknown"}},"last_loss_stop":null}`)
		case "/api/bot/remote_audit":
			fmt.Fprint(w, `{"records":[]}`)
		case "/api/bot/log":
			http.Error(w, "private log read error", http.StatusInternalServerError)
		case "/api/bot/kline/series":
			switch r.URL.Query().Get("sid") {
			case "1":
				fmt.Fprint(w, `{"data":null}`)
			case "2":
				fmt.Fprint(w, `{"data":[{"Values":{"close":4}}]}`)
			case "3":
				http.Error(w, "private series error", http.StatusForbidden)
			case "4":
				fmt.Fprint(w, `{}`)
			default:
				t.Errorf("unexpected sid %s", r.URL.Query().Get("sid"))
			}
		default:
			t.Errorf("unexpected route %s", r.URL.Path)
		}
	}))
	node.DiskPath = filepath.Join(t.TempDir(), "private missing directory")
	for sid := int32(1); sid <= 4; sid++ {
		node.Series = append(node.Series, SeriesCheck{SID: sid, Period: time.Minute, Timeframe: "1m", Bars: 2})
	}
	report := node.collect(context.Background(), time.UnixMilli(probeNowMS), time.Minute, 10)
	assertProbeCounts(t, report.Findings, map[string]int{"data_gap": 2})
	assertProbeCounts(t, report.Unavailable, map[string]int{
		"market_stale": 1, "strategy_stalled": 1, "reconciliation": 1, "circuit_breaker": 1,
		"order_pending": 1, "audit_dropped": 1, "log_unhealthy": 1, "data_gap": 3, "disk_low": 1,
	})
	body, err := json.Marshal(report)
	if err != nil || strings.Contains(string(body), "private") {
		t.Fatalf("report exposes raw diagnostics: %s, %v", body, err)
	}
}

func TestProbeCollectUnreachableStillChecksDisk(t *testing.T) {
	node := newProbeTestTarget(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/bot/exec_status" {
			t.Errorf("unexpected route after exec status failure: %s", r.URL.Path)
		}
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	}))
	node.DiskPath = t.TempDir()
	node.Series = []SeriesCheck{{SID: 1, Period: time.Minute, Timeframe: "1m", Bars: 2}}
	// 101% forces a low-space result on every supported filesystem.
	report := node.collect(context.Background(), time.UnixMilli(probeNowMS), time.Minute, 101)
	wantFindings := map[string]int{"node_unreachable": 1}
	wantUnavailable := map[string]int{
		"market_stale": 1, "strategy_stalled": 1, "reconciliation": 1, "circuit_breaker": 1,
		"order_pending": 1, "audit_dropped": 1, "log_unhealthy": 1, "data_gap": 1,
	}
	if _, err := diskFreePercent(node.DiskPath); err == nil {
		wantFindings["disk_low"] = 1
	} else {
		wantUnavailable["disk_low"] = 1
	}
	assertProbeCounts(t, report.Findings, wantFindings)
	assertProbeCounts(t, report.Unavailable, wantUnavailable)
}

func newProbeTestTarget(t *testing.T, handler http.Handler) target {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.ContentLength != 0 || r.Header.Get("X-Account") != "test-account" {
			t.Errorf("unexpected probe request: %s %s", r.Method, r.URL)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	return target{Node: Node{ID: "test-node", Origin: server.URL, Account: "test-account"}, client: server.Client()}
}

func assertProbeCounts(t *testing.T, findings []Finding, want map[string]int) {
	t.Helper()
	got := make(map[string]int, len(findings))
	for _, finding := range findings {
		if _, duplicate := got[finding.Code]; duplicate {
			t.Errorf("duplicate finding %q", finding.Code)
		}
		if !slices.Contains([]string{"/dash/exec", "/dash/series", "/dash/risk", "/dash/audit", "/dash/log", "/dash/inspect"}, finding.Path) {
			t.Errorf("unexpected path in finding %+v", finding)
		}
		got[finding.Code] = finding.Count
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("finding counts = %v, want %v", got, want)
	}
}
