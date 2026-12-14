package trader

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/biz/control"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

func TestMCPApprovalAudit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.jsonl")
	writer := control.NewRemoteAuditWriter(path, control.RemoteAuditQueueSize)
	service := &control.RemoteCommandService{Deps: &biz.RuntimeDeps{
		Env: &rtenv.Env{},
	}, Audit: writer, Now: time.Now}
	t.Cleanup(writer.Stop)
	const old = `{"source":"mcp","account":"acc","approval_id":"old","status":"ok"}`
	// The window starts inside an oversized line.
	if err := os.WriteFile(path, []byte(old+"\n"+strings.Repeat("x", control.McpApprovalAuditTailBytes)+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cmd := control.RemoteCommand{Source: control.RemoteSourceMCP, Account: "acc", Action: control.RemoteActionCloseOrder}
	for _, tc := range []struct {
		id, source, account, status string
	}{
		{"ok", control.RemoteSourceMCP, "acc", "rejected"},
		{"ok", control.RemoteSourceMCP, "acc", "ok"},
		{"ok", control.RemoteSourceMCP, "acc", "rate_limited"},
		{"rejected", control.RemoteSourceMCP, "acc", "rejected"},
		{"limited", control.RemoteSourceMCP, "acc", "rate_limited"},
		{"error", control.RemoteSourceMCP, "acc", "error"},
		{"in_progress", control.RemoteSourceMCP, "acc", "in_progress"},
		{"idempotent", control.RemoteSourceMCP, "acc", "idempotent"},
		{"other_account", control.RemoteSourceMCP, "other", "ok"},
		{"web", control.RemoteSourceWeb, "acc", "ok"},
		{"", control.RemoteSourceMCP, "acc", "ok"},
		{"different_id", control.RemoteSourceMCP, "acc", "ok"},
	} {
		cmd.Source, cmd.Account = tc.source, tc.account
		cmd.Approval = &control.RemoteMCPApproval{Id: tc.id}
		_ = service.AppendRemoteAudit(cmd, tc.status, nil, nil)
	}
	writer.Stop()
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		t.Fatal(err)
	}
	_, writeErr := file.WriteString(`{"source":"mcp","account":"acc","approval_id":"unterminated","status":"ok"}`)
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if writeErr != nil {
		t.Fatal(writeErr)
	}
	// The reader must not request an append, even if a writer looks active.
	service.Audit = control.NewRemoteAuditWriter(path, 1)
	service.Audit.Started.Store(true)
	got, err := service.MCPApprovalAudit("acc", []string{
		"ok", "rejected", "limited", "error", "in_progress", "idempotent",
		"other_account", "web", "old", "unterminated", "",
	})
	if err != nil || len(got) != 3 || got["ok"].Status != "ok" ||
		got["rejected"].Status != "rejected" || got["limited"].Status != "rate_limited" {
		t.Fatalf("approval audit = %+v, %v", got, err)
	}
}

func TestRemoteAuditConcurrentStopAndRestart(t *testing.T) {
	deps := &biz.RuntimeDeps{
		Env: &rtenv.Env{Core: &core.State{}, Config: config.NewSpecWithDirs(&config.Config{Name: "concurrent-audit"}, t.TempDir(), "")},

		Trading: biz.NewTradingState(),
	}
	t.Cleanup(deps.Core.Stop)
	service := control.NewRemoteCommandService(deps)
	other := control.NewRemoteCommandService(deps)
	if other.Audit != service.Audit {
		t.Fatal("services on the same runtime do not share an audit writer")
	}
	cmd := control.RemoteCommand{Source: control.RemoteSourceWeb, Account: "acc", Action: control.RemoteActionCloseOrder}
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
				_ = service.AppendRemoteAudit(local, "ok", nil, nil)
			}
			ready.Done()
			<-raceStop
			// Further submissions may race with stop.
			_ = other.AppendRemoteAudit(local, "late", nil, nil)
		}()
	}
	ready.Wait()
	close(raceStop)
	deps.Core.Stop()
	all.Wait()

	deps.Core = &core.State{}
	t.Cleanup(deps.Core.Stop)
	restarted := control.NewRemoteCommandService(deps)
	rows, err := restarted.RemoteAudit(control.RemoteAuditFilter{Account: "acc", Limit: 200})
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
	_ = restarted.AppendRemoteAudit(cmd, "ok", nil, nil)
	rows, err = restarted.RemoteAudit(control.RemoteAuditFilter{Account: "acc", Limit: 1})
	if err != nil || len(rows) != 1 || rows[0].OrderID != cmd.OrderID {
		t.Fatalf("latest record after restart = %+v, error = %v", rows, err)
	}
}

func TestRemoteAuditFullQueue(t *testing.T) {
	writer := control.NewRemoteAuditWriter(filepath.Join(t.TempDir(), "logs", "audit.jsonl"), 1)
	// Hold the consumer back to make saturation deterministic.
	writer.Started.Store(true)
	service := &control.RemoteCommandService{Deps: &biz.RuntimeDeps{
		Env: &rtenv.Env{},
	}, Audit: writer, Now: time.Now}
	cmd := control.RemoteCommand{Account: "acc", OrderID: 1}
	submitted := make(chan struct{})
	go func() {
		_ = service.AppendRemoteAudit(cmd, "first", nil, nil)
		for range 3 {
			_ = service.AppendRemoteAudit(cmd, "dropped", nil, nil)
		}
		close(submitted)
	}()
	select {
	case <-submitted:
	case <-time.After(time.Second):
		go writer.RunWithBotClose()
		t.Cleanup(writer.Stop)
		t.Fatal("audit enqueue blocked on a full queue")
	}
	go writer.RunWithBotClose()
	t.Cleanup(writer.Stop)
	writer.Stop()
	rows, err := service.RemoteAudit(control.RemoteAuditFilter{Account: "acc"})
	if err != nil || len(rows) != 1 || rows[0].Status != "first" || service.RemoteAuditDropped() != 3 {
		t.Fatalf("rows = %+v, dropped = %d, error = %v", rows, service.RemoteAuditDropped(), err)
	}
}

func TestRemoteAuditAppendsIdleBatch(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.jsonl")
	writer := control.NewRemoteAuditWriter(path, 1)
	t.Cleanup(writer.Stop)
	writer.Enqueue(control.RemoteAuditRecord{Account: "acc", OrderID: 42})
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

func TestRemoteAuditReopenAfterUnterminatedTail(t *testing.T) {
	for _, tc := range []struct {
		name string
		tail string
		want []int64
	}{
		{"torn record", `{"account":"acc","order_id":`, []int64{4, 3, 1}},
		{"valid record", `{"account":"acc","order_id":2}`, []int64{4, 3, 2, 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			deps := &biz.RuntimeDeps{
				Env: &rtenv.Env{Core: &core.State{}, Config: config.NewSpecWithDirs(&config.Config{Name: "audit-tail"}, dir, "")},
			}
			t.Cleanup(deps.Core.Stop)
			service := control.NewRemoteCommandService(deps)
			path := service.Audit.Path
			if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
				t.Fatal(err)
			}
			history := "{\"account\":\"acc\",\"order_id\":1}\n" + tc.tail
			if err := os.WriteFile(path, []byte(history), 0o600); err != nil {
				t.Fatal(err)
			}
			service.Audit.Enqueue(control.RemoteAuditRecord{Account: "acc", OrderID: 3})
			service.Audit.Enqueue(control.RemoteAuditRecord{Account: "acc", OrderID: 4})
			deps.Core.Stop()

			deps.Core = &core.State{}
			t.Cleanup(deps.Core.Stop)
			reopened := control.NewRemoteCommandService(deps)
			rows, err := reopened.RemoteAudit(control.RemoteAuditFilter{Account: "acc"})
			if err != nil || len(rows) != len(tc.want) {
				t.Fatalf("rows = %+v, want order IDs %v, error = %v", rows, tc.want, err)
			}
			for i, orderID := range tc.want {
				if rows[i].OrderID != orderID {
					t.Fatalf("row %d order ID = %d, want %d", i, rows[i].OrderID, orderID)
				}
			}
			data, err := os.ReadFile(path)
			if err != nil || !bytes.HasPrefix(data, []byte(history+"\n")) {
				t.Fatalf("original audit bytes were changed: %q, error = %v", data, err)
			}
		})
	}
}

func TestRemoteAuditStateExitFlush(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.jsonl")
	state := core.NewStateWith()
	writer := control.GetRemoteAuditWriter(nil, state, path)
	t.Cleanup(state.Stop)
	writer.Enqueue(control.RemoteAuditRecord{Account: "acc", OrderID: 42})
	state.Stop()
	reopened := &control.RemoteCommandService{Deps: &biz.RuntimeDeps{
		Env: &rtenv.Env{},
	}, Audit: control.GetRemoteAuditWriter(nil, nil, path)}
	rows, err := reopened.RemoteAudit(control.RemoteAuditFilter{Account: "acc"})
	if err != nil || len(rows) != 1 || rows[0].OrderID != 42 {
		t.Fatalf("records after exit = %+v, error = %v", rows, err)
	}
}

func BenchmarkRemoteAuditEnqueue(b *testing.B) {
	writer := control.NewRemoteAuditWriter("", 1)
	writer.Started.Store(true)
	service := &control.RemoteCommandService{Deps: &biz.RuntimeDeps{
		Env: &rtenv.Env{},
	}, Audit: writer, Now: time.Now}
	cmd := control.RemoteCommand{Source: control.RemoteSourceWeb, Actor: "perf", Account: "default", Action: control.RemoteActionTradingSwitch, Enable: true}
	result := &control.RemoteCommandResult{}
	b.ReportAllocs()
	for b.Loop() {
		_ = service.AppendRemoteAudit(cmd, "ok", result, nil)
		<-writer.Queue
	}
}

func BenchmarkRemoteConfiguredAccepted(b *testing.B) {
	const burstSize = 128
	const account = "default"
	const untilMS = blStartMS + 60_000
	level := log.GetLevel()
	log.SetLevel(zap.ErrorLevel)
	b.Cleanup(func() { log.SetLevel(level) })

	dir := b.TempDir()
	state, stateErr := core.NewState(nil)
	if stateErr != nil {
		b.Fatal(stateErr)
	}
	b.Cleanup(state.Close)
	accounts := map[string]*config.AccountConfig{account: {}}
	snapshot := config.NewSpecWithDirs(&config.Config{Name: "perf-remote", Accounts: accounts}, dir, "")
	service := control.NewRemoteCommandService(&biz.RuntimeDeps{
		Env: &rtenv.Env{Core: state, Clock: btime.NewClockState(true, nil), Config: snapshot},

		Accounts: rtenv.NewAccountBook(accounts),
	})
	now := time.UnixMilli(blStartMS)
	service.Now = func() time.Time {
		now = now.Add(time.Second)
		return now
	}
	enable := control.RemoteCommand{Source: control.RemoteSourceWeb, Actor: "perf", Account: account, Action: control.RemoteActionTradingSwitch, Enable: true}
	pause := enable
	pause.Enable, pause.UntilMS = false, untilMS

	// Warm up the command path and wait for the worker to open the audit file.
	if result, runErr := service.Run(enable); runErr != nil || result == nil || result.UntilMS != 0 {
		b.Fatalf("warm-up: result=%+v error=%v", result, runErr)
	}
	service.Audit.WaitForAppend()

	b.ReportAllocs()
	n := 0
	for b.Loop() {
		cmd := pause
		if n%2 == 1 {
			cmd = enable
		}
		result, runErr := service.Run(cmd)
		if runErr != nil || result == nil || result.UntilMS != cmd.UntilMS {
			b.Fatalf("switch enable=%t: result=%+v error=%v", cmd.Enable, result, runErr)
		}
		n++
		if n%burstSize == 0 {
			b.StopTimer()
			service.Audit.WaitForAppend()
			b.StartTimer()
		}
	}

	state.Stop()
	if dropped := service.RemoteAuditDropped(); dropped != 0 {
		b.Fatalf("audit queue dropped %d records", dropped)
	}
	file, err := os.Open(service.Audit.Path)
	if err != nil {
		b.Fatal(err)
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	written := 0
	for scanner.Scan() {
		written++
		if !json.Valid(scanner.Bytes()) {
			b.Fatalf("invalid audit JSON at line %d", written)
		}
	}
	if err := scanner.Err(); err != nil {
		b.Fatal(err)
	}
	if written != b.N+1 {
		b.Fatalf("audit file has %d records, want %d including warm-up", written, b.N+1)
	}
}
