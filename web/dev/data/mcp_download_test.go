package data

import (
	"context"
	"testing"

	"github.com/banbox/banbot/data"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/pkg/cliui"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

func TestMCPDownloadUsesSharedWorkerAndTaskID(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	defer func() { s.Stop(); s.Join() }()
	bindTestMarkets(s, fakeVenue("fixture", banexg.MarketSpot))
	var calls int
	s.maintenance = func(_ context.Context, deps *data.RuntimeDeps, args *DataToolsArgs, _ *cliui.StagedPrg) *errs.Error {
		calls++
		if exgvenue.VenueID(deps.Exchange) != "fixture" || deps.Symbols != s.Data.Symbols || args.Market != "fixture_spot" || args.Action != "download" || args.Pairs[0] != "BTC/USDT" || args.Periods[0] != "1m" {
			return errs.NewMsg(errs.CodeParamInvalid, "incorrect maintenance arguments")
		}
		return nil
	}
	args := map[string]any{"idempotency_key": "download-1", "market": "fixture_spot",
		"pairs": []string{"BTC/USDT"}, "periods": []string{"1m"}, "start_ms": 60000, "end_ms": 180000}
	registry := mcpRegistry(s)
	submitted := callMCP(t, registry, mcp.Run, "submit_data_download", args)
	if submitted.Error != nil || submitted.Source.TaskID == nil {
		t.Fatalf("submit download: %+v", submitted)
	}
	retried := callMCP(t, registry, mcp.Run, "submit_data_download", args)
	if retried.Error != nil || retried.Source.TaskID == nil || *submitted.Source.TaskID != *retried.Source.TaskID {
		t.Fatalf("retry download: %+v", retried)
	}
	s.Join()
	found := callMCP(t, registry, mcp.Read, "get_task", map[string]any{"task_id": *submitted.Source.TaskID})
	if found.Error != nil || found.Data.(map[string]any)["status"] != float64(ormu.BtStatusDone) || calls != 1 {
		t.Fatalf("download result: %+v (worker calls: %d)", found, calls)
	}
}
