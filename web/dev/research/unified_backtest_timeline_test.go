package research

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/workspace/report"
	"github.com/gofiber/fiber/v2"
)

func TestFactorTimelineRouteReadsTaskArtifacts(t *testing.T) {
	server := newTestDevServer(t.TempDir())
	t.Cleanup(func() { server.Stop() })
	queries, conn, connErr := server.Conn()
	if connErr != nil {
		t.Fatal(connErr)
	}
	task, err := queries.AddTask(t.Context(), ormu.AddTaskParams{Mode: "backtest", Path: "factor", Status: ormu.BtStatusFail})
	conn.Close()
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(server.BacktestDir(), "factor", "run")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string]string{
		"run.json":      `{"Version":1,"Status":"incomplete","Results":[{"Engine":"factor","StrategyID":"alpha","AccountID":"account"}]}`,
		"resolved.json": `{"version":1,"strategies":[{"strategy_id":{"value":"alpha"},"account_id":{"value":"account"},"definition":{"value":"example"}}]}`,
		"events.jsonl":  `{"Kind":"decision","DecisionTime":11,"PortfolioID":"p1","Spec":{"StrategyID":"alpha","AccountID":"account","SnapshotID":"s1"},"Targets":{"9":0}}` + "\n",
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	app := fiber.New()
	regAPI(server, app.Group("/api/dev"))
	url := fmt.Sprintf("/api/dev/bt_factor_timeline?task_id=%d&line=1", task.ID)
	rsp, err := app.Test(httptest.NewRequest(http.MethodGet, url, nil), -1)
	if err != nil {
		t.Fatal(err)
	}
	defer rsp.Body.Close()
	var timeline report.FactorTimeline
	if err := json.NewDecoder(rsp.Body).Decode(&timeline); rsp.StatusCode != http.StatusOK || err != nil || len(timeline.Decisions) != 1 || timeline.Decision == nil || !strings.Contains(string(timeline.Resolved), `"example"`) {
		t.Fatalf("unexpected timeline response status=%d body=%+v error=%v", rsp.StatusCode, timeline, err)
	}
}
