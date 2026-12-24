package live

import (
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/banbox/banbot/biz/control"
	"github.com/banbox/banbot/config"
)

// A time range is answered by the server, so a busy hour is complete and not limited to the newest 200 rows.
func TestAuditRangeIsFilteredAndPagedByTheServer(t *testing.T) {
	app, h := liveMCPTestApp(t, config.LiveMCPConfig{Enable: true, Level: "trade"})
	before := time.Now().UnixMilli()
	add := func(account, actor string, n int) {
		for i := range n {
			cmd := control.RemoteCommand{Source: control.RemoteSourceWeb, Actor: fmt.Sprintf("%s-%d", actor, i), Account: account, Action: control.RemoteActionSetEntryPause}
			if err := h.Remote.AppendRemoteAudit(cmd, "ok", nil, nil); err != nil {
				t.Fatal(err)
			}
		}
	}
	add("acc", "mine", 205)
	add("foreign", "theirs", 3)
	after := time.Now().UnixMilli() + 1
	read := func(query string) (actors []string, next string) {
		code, body := adviceCall(t, app, http.MethodGet, "/api/bot/remote_audit?"+query, "trading-admin", "acc", "")
		var out struct {
			Records    []struct{ Actor string }
			NextCursor string `json:"next_cursor"`
		}
		if err := json.Unmarshal([]byte(body), &out); err != nil || code != 200 {
			t.Fatalf("%s: %d %s", query, code, body)
		}
		for _, r := range out.Records {
			actors = append(actors, r.Actor)
		}
		return actors, out.NextCursor
	}
	span := fmt.Sprintf("limit=200&from_ms=%d&to_ms=%d", before, after)
	first, next := read(span)
	if len(first) != 200 || first[0] != "mine-204" || next == "" {
		t.Fatalf("first page: %d %v %q", len(first), first, next)
	}
	rest, next := read(span + "&cursor=" + next)
	if len(rest) != 5 || rest[4] != "mine-0" || next != "" {
		t.Fatalf("second page: %v %q", rest, next)
	}
	if none, _ := read(fmt.Sprintf("from_ms=%d", after+1000)); len(none) != 0 {
		t.Fatalf("future: %v", none)
	}
	if none, _ := read(fmt.Sprintf("to_ms=%d", before)); len(none) != 0 {
		t.Fatalf("past: %v", none)
	}
	// without a range the list stays the newest 200
	if latest, next := read("limit=200"); len(latest) != 200 || next != "" {
		t.Fatalf("latest: %d %q", len(latest), next)
	}
}
