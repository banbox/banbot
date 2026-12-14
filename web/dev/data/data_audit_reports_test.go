package data

import (
	"encoding/json"
	"fmt"
	"github.com/banbox/banbot/web/workspace/httpguard"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/web/dev/common"
	wdata "github.com/banbox/banbot/web/workspace/data"

	"github.com/banbox/banbot/biz/audit"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banexg"
	"github.com/gofiber/fiber/v2"
)

const auditListURL = "/api/dev/data_audit_reports"
const auditDetailURL = "/api/dev/data_audit_report"

func dataAuditTestApp(dir string) *fiber.App {
	server := &Handlers{Core: &common.Core{Data: &data.RuntimeDeps{
		Env: &rtenv.Env{Config: config.NewSpecWithDirs(nil, dir, "")},
	}}}
	app := fiber.New()
	httpguard.MountStrict(app.Group("/api/dev"), server.AuditOps())
	return app
}

func dataAuditTestGet(t *testing.T, app *fiber.App, target string, status int) []byte {
	t.Helper()
	res, err := app.Test(httptest.NewRequest("GET", target, nil), -1)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != status {
		t.Fatalf("%s = %d, want %d: %s", target, res.StatusCode, status, body)
	}
	if status == 200 && res.Header.Get("Cache-Control") != "no-store" {
		t.Fatal("audit response can be cached")
	}
	return body
}

func dataAuditTestWrite(t *testing.T, dir, id string, artifact any) {
	t.Helper()
	raw, err := json.Marshal(artifact)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, id+".json"), raw, 0600); err != nil {
		t.Fatal(err)
	}
}

func dataAuditTestDir(t *testing.T, instance string) string {
	t.Helper()
	dir := filepath.Join(instance, wdata.AuditReportDir)
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	return dir
}

func dataAuditTestFunding() audit.FundingReport {
	return audit.FundingReport{
		Account: ledger.AccountKey{VenueSessionIdentity: "private-session", Account: "private-account", SettlementDomain: "USDT"},
		StartMS: 100, StopMS: 200, Matched: 5,
		Missing: []banexg.FundingCash{{ID: "event", AtMS: 120, Amount: "9007199254740993.01"}},
	}
}

func TestDataAuditReportsAndDetails(t *testing.T) {
	instance := t.TempDir()
	dir := dataAuditTestDir(t, instance)
	app := dataAuditTestApp(instance)
	funding := dataAuditTestFunding()
	dataAuditTestWrite(t, dir, "funding", funding)
	digest := strings.Repeat("ab", 32)
	refresh := map[string]any{
		"stage": `C:\private-stage\review.gob`, "stage_sha256": digest, "applied": false,
		"review":          audit.RefreshReport{Changes: []audit.RowChange{{TimeMS: 250, ChangedFields: []string{"custom"}}}},
		"baseline_alerts": []audit.FlatAlert{{TimeMS: 225}}, "candidate_alerts": nil,
	}
	dataAuditTestWrite(t, dir, "refresh", refresh)
	refresh["review"] = audit.RefreshReport{}
	refresh["baseline_alerts"] = nil
	dataAuditTestWrite(t, dir, "empty", refresh)
	for i, id := range []string{"empty", "refresh", "funding"} {
		when := time.Unix(int64(i+1), 0)
		if err := os.Chtimes(filepath.Join(dir, id+".json"), when, when); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		query string
		ids   string
	}{
		{"", "funding,refresh,empty"},
		{"?archive=review.gob", "refresh,empty"},
		{"?start=199&end=225", "funding"},
		{"?start=200&end=226", "refresh"},
		{"?archive=review.gob&start=250", "refresh"},
		{"?start=251", ""},
		{"?end=100", ""},
	} {
		body := dataAuditTestGet(t, app, auditListURL+tc.query, 200)
		var result struct{ Items []wdata.AuditSummary }
		if err := json.Unmarshal(body, &result); err != nil || result.Items == nil {
			t.Fatalf("list = %s, err = %v", body, err)
		}
		ids := make([]string, 0, len(result.Items))
		for _, report := range result.Items {
			ids = append(ids, report.ID)
		}
		if strings.Join(ids, ",") != tc.ids || strings.Contains(string(body), `"report"`) {
			t.Fatalf("list %s = %s", tc.query, body)
		}
	}
	for _, tc := range []struct {
		id, omitted string
		expected    []string
	}{
		{"funding", "private-", []string{`"kind":"funding"`, `"start_ms":100`, `"end_ms":200`, `"matched":5`, "9007199254740993.01"}},
		{"refresh", "private-stage", []string{`"archive":"review.gob"`, `"start_ms":225`, `"end_ms":251`, digest, `"changed_fields":["custom"]`}},
		{"empty", `"start_ms"`, []string{`"kind":"refresh-review"`}},
	} {
		body := string(dataAuditTestGet(t, app, auditDetailURL+"?id="+tc.id, 200))
		if strings.Contains(body, tc.omitted) {
			t.Fatalf("detail %s exposed %q: %s", tc.id, tc.omitted, body)
		}
		for _, value := range tc.expected {
			if !strings.Contains(body, value) {
				t.Fatalf("detail %s lacks %s: %s", tc.id, value, body)
			}
		}
	}
	other := dataAuditTestApp(t.TempDir())
	dataAuditTestGet(t, other, auditDetailURL+"?id=funding", 404)
	if body := string(dataAuditTestGet(t, other, auditListURL, 200)); body != `{"items":[]}` {
		t.Fatalf("other runtime list = %s", body)
	}
}

func TestDataAuditReportConfinementAndInjection(t *testing.T) {
	instance := t.TempDir()
	dir := dataAuditTestDir(t, instance)
	app := dataAuditTestApp(instance)
	dataAuditTestWrite(t, instance, "outside", dataAuditTestFunding())
	dataAuditTestWrite(t, dir, "inside", dataAuditTestFunding())
	for _, query := range []string{
		"", "?id=", "?id=../outside", "?id=..%2Foutside", "?id=%252e%252e%252foutside",
		"?id=%2Fetc%2Fpasswd", "?id=..%5Coutside", "?id=file%3Aoutside", "?id=inside%00", "?id=inside.json",
		"?id=inside&id=outside", "?id=inside%26id%3Doutside", "?id=inside&path=outside", "?id=%xx",
	} {
		dataAuditTestGet(t, app, auditDetailURL+query, 400)
	}
	for _, query := range []string{
		"?archive=..%2Foutside", "?archive=stage%5Coutside", "?archive=outside%22%20OR%201%3D1", "?archive=",
		"?start=200&end=100", "?start=-1", "?start=", "?start=1e3", "?end=9223372036854775808", "?start=0&start=5",
	} {
		dataAuditTestGet(t, app, auditListURL+query, 400)
	}
	for name, target := range map[string]string{"escape": filepath.Join(instance, "outside.json"), "alias": "inside.json"} {
		if err := os.Symlink(target, filepath.Join(dir, name+".json")); err != nil {
			t.Skipf("symlinks unavailable: %v", err)
		}
		dataAuditTestGet(t, app, auditDetailURL+"?id="+name, 404)
	}
	other := t.TempDir()
	if err := os.Symlink(dir, filepath.Join(other, wdata.AuditReportDir)); err != nil {
		t.Fatal(err)
	}
	dataAuditTestGet(t, dataAuditTestApp(other), auditDetailURL+"?id=inside", 404)
	if body := string(dataAuditTestGet(t, dataAuditTestApp(other), auditListURL, 200)); body != `{"items":[]}` {
		t.Fatalf("symlinked report directory exposed: %s", body)
	}
}

func TestDataAuditReportBoundsAndInvalidArtifacts(t *testing.T) {
	instance := t.TempDir()
	dir := dataAuditTestDir(t, instance)
	app := dataAuditTestApp(instance)
	dataAuditTestWrite(t, dir, "safe", dataAuditTestFunding())
	valid, err := os.ReadFile(filepath.Join(dir, "safe.json"))
	if err != nil {
		t.Fatal(err)
	}
	for id, raw := range map[string]string{
		"broken":        `{"api_key":"private-token"}`,
		"trailing":      string(valid) + ` {}`,
		"unknown-field": strings.TrimSuffix(string(valid), "}") + `,"api_key":"private-token"}`,
	} {
		if err := os.WriteFile(filepath.Join(dir, id+".json"), []byte(raw), 0600); err != nil {
			t.Fatal(err)
		}
		body := string(dataAuditTestGet(t, app, auditDetailURL+"?id="+id, 422))
		if strings.Contains(body, dir) || strings.Contains(body, "private-token") {
			t.Fatalf("error exposed local path or file contents: %s", body)
		}
	}
	bigPath := filepath.Join(dir, "oversized.json")
	if err := os.WriteFile(bigPath, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(bigPath, wdata.AuditMaxFileBytes+1); err != nil {
		t.Fatal(err)
	}
	dataAuditTestGet(t, app, auditDetailURL+"?id=oversized", 422)
	if body := string(dataAuditTestGet(t, app, auditListURL, 200)); !strings.Contains(body, `"id":"safe"`) || strings.Contains(body, `"id":"oversized"`) {
		t.Fatalf("bounded list = %s", body)
	}
	for i := range wdata.AuditMaxEntries {
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("extra-%d", i)), nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	dataAuditTestGet(t, app, auditListURL, 503)
	dataAuditTestGet(t, app, auditDetailURL+"?id=safe", 200)
}
