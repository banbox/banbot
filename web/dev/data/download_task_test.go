package data

import (
	"fmt"
	"net/http"
	"testing"

	"github.com/banbox/banbot/web/dev/common"

	"github.com/banbox/banbot/orm/ormu"
)

func TestDownloadTaskDetails(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	t.Cleanup(func() { s.Stop() })
	q, conn, err := s.Conn()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	task, insertErr := q.AddTask(t.Context(), ormu.AddTaskParams{
		Mode: common.McpDownloadMode, Status: ormu.BtStatusRunning, Pairs: "BTC/USDT",
		Periods: "5m", CreateAt: 20, StartAt: 10, StopAt: 15, Config: "private",
	})
	if insertErr != nil {
		t.Fatal(insertErr)
	}
	path := fmt.Sprintf("download_task?id=%d", task.ID)
	var body map[string]any
	btExtRequest(t, s, http.MethodGet, path, nil, 200, &body)
	if body["status"] != float64(ormu.BtStatusRunning) || body["pairs"] != "BTC/USDT" ||
		body["periods"] != "5m" || body["config"] != nil || body["startAt"] != float64(10) {
		t.Fatalf("unexpected task details: %+v", body)
	}
	if err := q.UpdateTask(t.Context(), ormu.UpdateTaskParams{ID: task.ID, Status: ormu.BtStatusDone, Progress: 1}); err != nil {
		t.Fatal(err)
	}
	btExtRequest(t, s, http.MethodGet, path, nil, 200, &body)
	if body["status"] != float64(ormu.BtStatusDone) || body["progress"] != float64(1) {
		t.Fatalf("unexpected terminal task: %+v", body)
	}
	other := btExtAddTask(t, s, ormu.AddTaskParams{})
	btExtRequest(t, s, http.MethodGet, fmt.Sprintf("download_task?id=%d", other.ID), nil, 404, nil)
	btExtRequest(t, s, http.MethodGet, "download_task?id=text", nil, 400, nil)
	btExtRequest(t, s, http.MethodGet, "download_task?id=999999", nil, 404, nil)
}
