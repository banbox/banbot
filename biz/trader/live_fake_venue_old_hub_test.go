package trader

import (
	"bytes"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/testkit"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
)

// fvOldHub serves the pending-command route as a hub that does not know the lift count: it refuses the request
// shape like any unknown field and hands everything else to the account's real hub.
type fvOldHub struct {
	mu            sync.Mutex
	refused, seen int
}

func (h *fvOldHub) counts() (int, int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.refused, h.seen
}

func fvStartOldHub(t *testing.T, port *testkit.LocalHubPort) (*fvOldHub, string) {
	t.Helper()
	// a unix socket path must be short
	dir, err := os.MkdirTemp("", "oh")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	path := filepath.Join(dir, "s")
	listener, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	h := &fvOldHub{}
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		unknown := bytes.Contains(body, []byte(`"RiskLifts"`))
		h.mu.Lock()
		h.seen++
		if unknown {
			h.refused++
		}
		h.mu.Unlock()
		var req struct {
			Account ledger.AccountKey
			Command exacct.PendingCommand
		}
		if unknown || r.URL.Path != "/v1/pending-command" || json.Unmarshal(body, &req) != nil {
			http.Error(w, "invalid hub request", http.StatusBadRequest)
			return
		}
		revision, err := port.ApplyPendingCommand(r.Context(), req.Account, req.Command)
		reply := map[string]any{"Result": revision}
		if code, ok := exacct.RejectionCode(err); ok {
			reply["Fault"] = map[string]any{"Rejected": code}
		} else if err != nil {
			http.Error(w, "hub operation failed", http.StatusConflict)
			return
		}
		_ = json.NewEncoder(w).Encode(reply)
	})}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })
	return h, path
}

// A hub downgraded below the lift count refuses the unknown field. The robot resends the create without it once,
// so neither that entry nor the commands after it are stuck, and omits it on later commands.
func TestLiveFakeVenueOlderHubDoesNotBlockCommands(t *testing.T) {
	w, rt, v, a := alignRig(t)
	w.setPrice(alignSym, 100) // the price the rig's position was opened at: closing it moves no cash
	a.port.down.Store(true)
	creates := len(v.createLog())
	fvBar(rt, alignSym, "2030-03-06 10:00", 100, fvOpenLong(t, "kept", 1))
	old, socket := fvStartOldHub(t, a.port.LocalHubPort)
	client := testkit.NewHubClient(socket)
	t.Cleanup(client.Close)
	a.port.via.Store(&fvPendingSender{client.ApplyPendingCommand})
	a.port.down.Store(false)
	if !a.mgr.FlushSends(60 * time.Second) {
		refused, seen := old.counts()
		t.Fatalf("commands stuck behind the refused field: %d of %d requests refused", refused, seen)
	}
	fvEventually(t, "the entry", func() bool { return len(v.createLog()) == creates+1 })
	if refused, seen := old.counts(); refused != 1 || seen != 2 {
		t.Fatalf("%d of %d requests refused, want the first of two", refused, seen)
	}
	// the exit that follows is not held up either
	fvBar(rt, alignSym, "2030-03-06 11:00", 100, func(job *strat.StratJob) {
		if err := engine.Of(job).SubmitExit(&strat.ExitReq{Tag: "out", EnterTag: "btc"}); err != nil {
			t.Fatal(err)
		}
	})
	fvEventually(t, "the exit", func() bool { return len(v.createLog()) == creates+2 })
	fvEventually(t, "their reports", v.reportsSettled)
	fvReady(t, a)
	fvBar(rt, alignSym, "2030-03-06 12:00", 100, fvOpenLong(t, "next", 1))
	if !a.mgr.FlushSends(60 * time.Second) {
		t.Fatal("the next entry is stuck")
	}
	fvEventually(t, "the next entry", func() bool { return len(v.createLog()) == creates+3 })
	// the next entry is built from a snapshot that still counts, so it is the client that omits the field
	if refused, seen := old.counts(); refused != 1 || seen != 3 {
		t.Fatalf("%d of %d requests refused, want no new one", refused, seen)
	}
}
