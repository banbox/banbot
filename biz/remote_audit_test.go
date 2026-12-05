package biz

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
)

func TestRemoteAuditConcurrentStopAndRestart(t *testing.T) {
	deps := RuntimeDeps{
		Core:   &core.State{},
		Config: config.NewSnapshotWithDirs(&config.Config{Name: "concurrent-audit"}, t.TempDir(), ""),
	}
	t.Cleanup(deps.Core.Stop)
	service := NewRemoteCommandServiceWithRuntimeDeps(deps)
	other := NewRemoteCommandServiceWithRuntimeDeps(deps)
	if other.audit != service.audit {
		t.Fatal("services on the same runtime do not share an audit writer")
	}
	cmd := RemoteCommand{Source: RemoteSourceWeb, Account: "acc", Action: RemoteActionCloseOrder}
	const producers = 8
	const perProducer = 16
	var ready, all sync.WaitGroup
	ready.Add(producers)
	all.Add(producers)
	raceStop := make(chan struct{})
	for producer := range producers {
		go func() {
			defer all.Done()
			local := cmd
			local.Actor = fmt.Sprint(producer)
			for i := range perProducer {
				local.OrderID = int64(1 + producer*perProducer + i)
				_ = service.appendRemoteAudit(local, "ok", nil, nil)
			}
			ready.Done()
			<-raceStop
			// Further submissions may race with stop.
			_ = other.appendRemoteAudit(local, "late", nil, nil)
		}()
	}
	ready.Wait()
	close(raceStop)
	deps.Core.Stop()
	all.Wait()

	deps.Core = &core.State{}
	t.Cleanup(deps.Core.Stop)
	restarted := NewRemoteCommandServiceWithRuntimeDeps(deps)
	rows, err := restarted.RemoteAudit(RemoteAuditFilter{Account: "acc", Limit: 200})
	if err != nil {
		t.Fatal(err)
	}
	seen := make(map[int64]bool)
	for _, row := range rows {
		if row.Status == "ok" {
			seen[row.OrderID] = true
		}
	}
	if len(seen) != producers*perProducer || restarted.RemoteAuditDropped() != 0 {
		t.Fatalf("restarted audit has %d unique records and %d drops", len(seen), restarted.RemoteAuditDropped())
	}
	cmd.OrderID = 1000
	_ = restarted.appendRemoteAudit(cmd, "ok", nil, nil)
	rows, err = restarted.RemoteAudit(RemoteAuditFilter{Account: "acc", Limit: 1})
	if err != nil || len(rows) != 1 || rows[0].OrderID != cmd.OrderID {
		t.Fatalf("latest record after restart = %+v, error = %v", rows, err)
	}
}

func TestRemoteAuditFullQueue(t *testing.T) {
	writer := newRemoteAuditWriter(filepath.Join(t.TempDir(), "logs", "audit.jsonl"), 1)
	// Hold the consumer back to make saturation deterministic.
	writer.started.Store(true)
	service := &RemoteCommandService{deps: &RuntimeDeps{}, audit: writer, now: time.Now}
	cmd := RemoteCommand{Account: "acc", OrderID: 1}
	submitted := make(chan struct{})
	go func() {
		_ = service.appendRemoteAudit(cmd, "first", nil, nil)
		for range 3 {
			_ = service.appendRemoteAudit(cmd, "dropped", nil, nil)
		}
		close(submitted)
	}()
	select {
	case <-submitted:
	case <-time.After(time.Second):
		go writer.run()
		t.Cleanup(writer.stop)
		t.Fatal("audit enqueue blocked on a full queue")
	}
	go writer.run()
	t.Cleanup(writer.stop)
	writer.stop()
	rows, err := service.RemoteAudit(RemoteAuditFilter{Account: "acc"})
	if err != nil || len(rows) != 1 || rows[0].Status != "first" || service.RemoteAuditDropped() != 3 {
		t.Fatalf("rows = %+v, dropped = %d, error = %v", rows, service.RemoteAuditDropped(), err)
	}
}

func TestRemoteAuditAppendsIdleBatch(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.jsonl")
	writer := newRemoteAuditWriter(path, 1)
	t.Cleanup(writer.stop)
	writer.enqueue(RemoteAuditRecord{Account: "acc", OrderID: 42})
	deadline := time.After(2 * time.Second)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			data, err := os.ReadFile(path)
			if err == nil && bytes.Contains(data, []byte(`"order_id":42`)) {
				return
			}
		case <-deadline:
			t.Fatal("idle audit batch was not appended")
		}
	}
}

func TestRemoteAuditLegacyExitFlush(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.jsonl")
	writer := getRemoteAuditWriter(nil, path)
	t.Cleanup(core.RunExitCalls)
	writer.enqueue(RemoteAuditRecord{Account: "acc", OrderID: 42})
	core.RunExitCalls()
	reopened := &RemoteCommandService{deps: &RuntimeDeps{}, audit: getRemoteAuditWriter(nil, path)}
	rows, err := reopened.RemoteAudit(RemoteAuditFilter{Account: "acc"})
	if err != nil || len(rows) != 1 || rows[0].OrderID != 42 {
		t.Fatalf("records after exit = %+v, error = %v", rows, err)
	}
}

func BenchmarkRemoteAuditEnqueue(b *testing.B) {
	writer := newRemoteAuditWriter("", 1)
	writer.started.Store(true)
	service := &RemoteCommandService{deps: &RuntimeDeps{}, audit: writer, now: time.Now}
	cmd := RemoteCommand{Source: RemoteSourceWeb, Actor: "perf", Account: "default", Action: RemoteActionTradingSwitch, Enable: true}
	result := &RemoteCommandResult{}
	b.ReportAllocs()
	for b.Loop() {
		_ = service.appendRemoteAudit(cmd, "ok", result, nil)
		<-writer.queue
	}
}
