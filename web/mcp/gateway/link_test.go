package gateway_test

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/mcp/gateway"
	"github.com/gorilla/websocket"
	protocol "github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	adminToken  = "admin_token_0123456789_abcdefghijklmnopq"
	writerToken = "writer_token_0123456789_abcdefghijklmnop"
)

type fleetGrant struct {
	Digest       string              `json:"sha256"`
	Subject      string              `json:"subject"`
	Audience     string              `json:"audience"`
	IssuedAt     time.Time           `json:"issued_at"`
	ExpiresAt    time.Time           `json:"expires_at"`
	Grants       map[string][]string `json:"grants"`
	WriteActions map[string][]string `json:"write_actions,omitempty"`
}

func fleetToken(token, subject string, ttl time.Duration, grants, writes map[string][]string) fleetGrant {
	now := time.Now().UTC()
	return fleetGrant{fmt.Sprintf("%x", sha256.Sum256([]byte(token))), subject, audience, now.Add(-time.Minute), now.Add(ttl), grants, writes}
}

type linkFixture struct {
	srv                  *httptest.Server
	clients, nodes, conf string
}

func newLinkFixture(t *testing.T, extra map[string]any, grants ...fleetGrant) *linkFixture {
	t.Helper()
	dir := t.TempDir()
	f := &linkFixture{clients: filepath.Join(dir, "tokens.json"), nodes: filepath.Join(dir, "nodes.json"), conf: filepath.Join(dir, "gateway.json")}
	writeJSON(t, f.clients, map[string]any{"tokens": grants, "revoked_sha256": []string{}})
	cfg := map[string]any{"audience": audience, "token_file": f.clients, "node_token_file": f.nodes, "max_token_hours": 72}
	for k, v := range extra {
		cfg[k] = v
	}
	writeJSON(t, f.conf, cfg)
	return f
}

func (f *linkFixture) start(t *testing.T) {
	t.Helper()
	g, err := gateway.Load(f.conf)
	if err != nil {
		t.Fatal(err)
	}
	f.srv = httptest.NewServer(g.Handler())
	t.Cleanup(func() { g.Close(); f.srv.Close() })
}

func (f *linkFixture) issue(t *testing.T, node, label, dashboard string, accounts ...string) string {
	t.Helper()
	token, err := gateway.IssueNodeToken(f.nodes, node, label, dashboard, accounts, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	return token
}

func (f *linkFixture) wsURL() string {
	return "ws" + strings.TrimPrefix(f.srv.URL, "http") + gateway.NodeWSPath
}

// fakeNode plays the robot side of the protocol.
type fakeNode struct {
	t       *testing.T
	conn    *websocket.Conn
	writeMu sync.Mutex
	reqs    chan gateway.Frame
	byes    chan gateway.Frame
	done    chan struct{}
	reply   func(gateway.Frame) *gateway.Frame
	mute    atomic.Bool
	pings   atomic.Int64
}

func okBody(data any) json.RawMessage {
	raw, _ := json.Marshal(map[string]any{"request_id": "r", "source": map[string]any{"version": "t", "timezone": "UTC"},
		"data": data, "data_at": time.Now().UTC()})
	return raw
}

func okReply(f gateway.Frame, data any) *gateway.Frame {
	return &gateway.Frame{Type: gateway.FrameRes, ID: f.ID, Status: 200, Body: okBody(data)}
}

func hello(node string, accounts ...string) gateway.Frame {
	return gateway.Frame{Type: gateway.FrameHello, Version: 1, NodeID: node, Label: "self-label", Accounts: accounts,
		WriteActions: []string{"set_trading_switch", "close_order", "trip_kill_switch"}, MaxInflight: 4}
}

func dialRaw(t *testing.T, url, token string, header http.Header) (*websocket.Conn, *http.Response, error) {
	if header == nil {
		header = http.Header{}
	}
	if token != "" {
		header.Set("Authorization", "Bearer "+token)
	}
	d := websocket.Dialer{Subprotocols: []string{gateway.NodeProtocol}, HandshakeTimeout: 3 * time.Second}
	return d.Dial(url, header)
}

func (f *linkFixture) join(t *testing.T, token string, h gateway.Frame, reply func(gateway.Frame) *gateway.Frame) *fakeNode {
	t.Helper()
	conn, _, err := dialRaw(t, f.wsURL(), token, nil)
	if err != nil {
		t.Fatal(err)
	}
	n := &fakeNode{t: t, conn: conn, reqs: make(chan gateway.Frame, 64), byes: make(chan gateway.Frame, 4), done: make(chan struct{}), reply: reply}
	t.Cleanup(func() { _ = conn.Close() })
	n.send(h)
	var answer gateway.Frame
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	if err := conn.ReadJSON(&answer); err != nil || answer.Type != gateway.FrameHello {
		if answer.Type == gateway.FrameBye {
			n.byes <- answer
			close(n.done)
			return n
		}
		t.Fatalf("hello answer %+v, %v", answer, err)
	}
	_ = conn.SetReadDeadline(time.Time{})
	go n.loop()
	return n
}

func (n *fakeNode) send(f gateway.Frame) {
	n.writeMu.Lock()
	defer n.writeMu.Unlock()
	_ = n.conn.WriteJSON(f)
}

func (n *fakeNode) loop() {
	defer close(n.done)
	for {
		var f gateway.Frame
		if err := n.conn.ReadJSON(&f); err != nil {
			return
		}
		switch f.Type {
		case gateway.FramePing:
			n.pings.Add(1)
			if !n.mute.Load() {
				n.send(gateway.Frame{Type: gateway.FramePong, ID: f.ID})
			}
		case gateway.FrameBye:
			n.byes <- f
		case gateway.FrameReq:
			n.reqs <- f
			if n.reply != nil {
				go func() {
					if res := n.reply(f); res != nil {
						n.send(*res)
					}
				}()
			}
		}
	}
}

func (n *fakeNode) closed(d time.Duration) bool {
	select {
	case <-n.done:
		return true
	case <-time.After(d):
		return false
	}
}

func jsonOf(t *testing.T, res *protocol.CallToolResult) map[string]any {
	t.Helper()
	raw, _ := json.Marshal(res.StructuredContent)
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func callRaw(t *testing.T, s *protocol.ClientSession, tool string, args map[string]any) (map[string]any, bool) {
	t.Helper()
	if args == nil {
		args = map[string]any{}
	}
	res, err := s.CallTool(t.Context(), &protocol.CallToolParams{Name: tool, Arguments: args})
	if err != nil {
		t.Fatalf("%s: %v", tool, err)
	}
	return jsonOf(t, res), res.IsError
}

func errStage(out map[string]any) string {
	e, _ := out["error"].(map[string]any)
	stage, _ := e["stage"].(string)
	return stage
}

func nodeEntry(t *testing.T, s *protocol.ClientSession, id string) map[string]any {
	t.Helper()
	out, failed := callRaw(t, s, "list_nodes", nil)
	if failed {
		t.Fatalf("list_nodes failed: %v", out)
	}
	items, _ := out["data"].([]any)
	for _, item := range items {
		if m := item.(map[string]any); m["node"] == id {
			return m
		}
	}
	t.Fatalf("node %s not listed in %v", id, out)
	return nil
}

func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if ok() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestReverseNodeReadsAndLifecycle(t *testing.T) {
	f := newLinkFixture(t, nil, fleetToken(clientToken, "alice", time.Hour, map[string][]string{"edge": {"paper"}, "gone": {"x"}}, nil))
	f.start(t)
	token := f.issue(t, "edge", "Edge Paper", "", "paper")
	session := connect(t, f.srv.URL, clientToken)
	if entry := nodeEntry(t, session, "edge"); entry["online"] != false || entry["mode"] != "link" {
		t.Fatalf("expected an offline linked node: %v", entry)
	}
	call(t, session, "get_balance", map[string]any{"node": "edge", "account": "paper"}, "offline")

	node := f.join(t, token, hello("edge", "paper"), func(r gateway.Frame) *gateway.Frame {
		if r.Subject != "alice" || r.Account != "paper" || r.Nonce == "" || r.TS == 0 || r.Write {
			t.Errorf("unexpected request frame: %+v", r)
		}
		return okReply(r, map[string]any{"tool": r.Name})
	})
	waitFor(t, "node online", func() bool { return nodeEntry(t, session, "edge")["online"] == true })
	entry := nodeEntry(t, session, "edge")
	if entry["label"] != "Edge Paper" || entry["last_seen"] == nil {
		t.Fatalf("the token label must win over the self-declared one: %v", entry)
	}
	res := call(t, session, "get_balance", map[string]any{"node": "edge", "account": "paper"}, "")
	if res.Data.Node != "edge" || !strings.Contains(string(res.Data.Data), "get_balance") || res.Data.DataAt == nil {
		t.Fatalf("unexpected reply: %+v", res.Data)
	}
	// An unlisted account on an online node stays unauthorized and never reaches the node.
	before := len(node.reqs)
	call(t, session, "get_balance", map[string]any{"node": "edge", "account": "other"}, "authorization")
	if len(node.reqs) != before {
		t.Fatal("denied request was forwarded")
	}

	node.conn.Close()
	waitFor(t, "node offline", func() bool { return nodeEntry(t, session, "edge")["online"] == false })
	call(t, session, "get_balance", map[string]any{"node": "edge", "account": "paper"}, "offline")
}

func TestReverseNodeOutOfOrderConcurrentReplies(t *testing.T) {
	f := newLinkFixture(t, nil, fleetToken(clientToken, "alice", time.Hour, map[string][]string{"edge": {"paper"}}, nil))
	f.start(t)
	token := f.issue(t, "edge", "", "", "paper")
	tools := []string{"get_balance", "get_risk_summary", "get_exec_status", "list_strat_jobs"}
	node := f.join(t, token, hello("edge", "paper"), func(r gateway.Frame) *gateway.Frame {
		// Later tools answer first, so replies cross on the wire.
		for i, tool := range tools {
			if tool == r.Name {
				time.Sleep(time.Duration(len(tools)-i) * 60 * time.Millisecond)
			}
		}
		return okReply(r, map[string]any{"tool": r.Name})
	})
	session := connect(t, f.srv.URL, clientToken)
	var wg sync.WaitGroup
	for _, tool := range tools {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res := call(t, session, tool, map[string]any{"node": "edge", "account": "paper"}, "")
			if !strings.Contains(string(res.Data.Data), `"`+tool+`"`) {
				t.Errorf("%s received %s", tool, res.Data.Data)
			}
		}()
	}
	wg.Wait()
	if len(node.reqs) != len(tools) {
		t.Fatalf("expected %d requests, saw %d", len(tools), len(node.reqs))
	}
	seen := map[string]bool{}
	for range tools {
		r := <-node.reqs
		if seen[r.ID] || seen[r.Nonce] {
			t.Fatalf("duplicate frame ID or nonce: %+v", r)
		}
		seen[r.ID], seen[r.Nonce] = true, true
	}
}

func TestReverseNodeDropFailsPendingRetryably(t *testing.T) {
	f := newLinkFixture(t, nil, fleetToken(clientToken, "alice", time.Hour, map[string][]string{"edge": {"paper"}}, nil))
	f.start(t)
	token := f.issue(t, "edge", "", "", "paper")
	node := f.join(t, token, hello("edge", "paper"), nil)
	session := connect(t, f.srv.URL, clientToken)
	result := make(chan readResult, 1)
	go func() {
		r, _ := read(t.Context(), session, "get_balance", map[string]any{"node": "edge", "account": "paper"})
		result <- r
	}()
	<-node.reqs
	node.conn.Close()
	select {
	case r := <-result:
		if r.Error == nil || r.Error.Code != mcp.CodeUnavailable || !r.Error.Retryable {
			t.Fatalf("expected a retryable unavailable error, got %+v", r.Error)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("pending request was not released")
	}
}

func TestReverseNodeRevocationDisconnects(t *testing.T) {
	restore := gateway.SetTimings(time.Second, 5*time.Second, 50*time.Millisecond)
	defer restore()
	f := newLinkFixture(t, nil, fleetToken(clientToken, "alice", time.Hour, map[string][]string{"edge": {"paper"}}, nil))
	f.start(t)
	token := f.issue(t, "edge", "", "", "paper")
	node := f.join(t, token, hello("edge", "paper"), nil)
	session := connect(t, f.srv.URL, clientToken)
	waitFor(t, "online", func() bool { return nodeEntry(t, session, "edge")["online"] == true })
	if n, err := gateway.RevokeNodeTokens(f.nodes, "edge"); err != nil || n != 1 {
		t.Fatalf("revoke: %d, %v", n, err)
	}
	select {
	case bye := <-node.byes:
		if bye.Code != "revoked" {
			t.Fatalf("unexpected bye %+v", bye)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("revoked node was not told to leave")
	}
	if !node.closed(3 * time.Second) {
		t.Fatal("revoked node stayed connected")
	}
	waitFor(t, "offline after revoke", func() bool { return nodeEntry(t, session, "edge")["online"] == false })
	if _, resp, err := dialRaw(t, f.wsURL(), token, nil); err == nil || resp == nil || resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("revoked token reconnected: %v", err)
	}
}

func TestReverseNodeDuplicateKicksOlderConnection(t *testing.T) {
	f := newLinkFixture(t, nil, fleetToken(clientToken, "alice", time.Hour, map[string][]string{"edge": {"paper"}}, nil))
	f.start(t)
	token := f.issue(t, "edge", "", "", "paper")
	which := func(name string) func(gateway.Frame) *gateway.Frame {
		return func(r gateway.Frame) *gateway.Frame { return okReply(r, map[string]any{"from": name}) }
	}
	first := f.join(t, token, hello("edge", "paper"), which("first"))
	second := f.join(t, token, hello("edge", "paper"), which("second"))
	select {
	case bye := <-first.byes:
		if bye.Code != "replaced" {
			t.Fatalf("unexpected bye %+v", bye)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("older connection was not replaced")
	}
	if !first.closed(2 * time.Second) {
		t.Fatal("older connection stayed open")
	}
	session := connect(t, f.srv.URL, clientToken)
	res := call(t, session, "get_balance", map[string]any{"node": "edge", "account": "paper"}, "")
	if !strings.Contains(string(res.Data.Data), "second") || len(second.reqs) != 1 || len(first.reqs) != 0 {
		t.Fatalf("request reached the wrong connection: %s", res.Data.Data)
	}
	// The old connection's cleanup must not take the new registration offline.
	time.Sleep(100 * time.Millisecond)
	if nodeEntry(t, session, "edge")["online"] != true {
		t.Fatal("replacement went offline")
	}
}

func TestReverseNodeHeartbeatTimeout(t *testing.T) {
	restore := gateway.SetTimings(100*time.Millisecond, 400*time.Millisecond, 50*time.Millisecond)
	defer restore()
	f := newLinkFixture(t, nil, fleetToken(clientToken, "alice", time.Hour, map[string][]string{"edge": {"paper"}}, nil))
	f.start(t)
	token := f.issue(t, "edge", "", "", "paper")
	node := f.join(t, token, hello("edge", "paper"), nil)
	session := connect(t, f.srv.URL, clientToken)
	time.Sleep(900 * time.Millisecond)
	if node.pings.Load() < 3 || nodeEntry(t, session, "edge")["online"] != true {
		t.Fatalf("a node that answers pings must stay online (pings=%d)", node.pings.Load())
	}
	node.mute.Store(true)
	waitFor(t, "heartbeat loss", func() bool { return nodeEntry(t, session, "edge")["online"] == false })
	if !node.closed(2 * time.Second) {
		t.Fatal("silent node stayed connected")
	}
}

func TestReverseNodeHandshakeRejections(t *testing.T) {
	f := newLinkFixture(t, nil, fleetToken(clientToken, "alice", time.Hour, map[string][]string{"edge": {"paper"}}, nil))
	f.start(t)
	token := f.issue(t, "edge", "", "", "paper")
	// Credentials of the wrong kind or state never upgrade.
	for name, tc := range map[string]struct {
		token  string
		header http.Header
		status int
	}{
		"missing":      {"", nil, http.StatusUnauthorized},
		"client token": {clientToken, nil, http.StatusUnauthorized},
		"bad prefix":   {strings.Replace(token, gateway.NodeTokenPrefix, "bbx_", 1), nil, http.StatusUnauthorized},
		"origin":       {token, http.Header{"Origin": {"https://evil.example"}}, http.StatusForbidden},
	} {
		if _, resp, err := dialRaw(t, f.wsURL(), tc.token, tc.header); err == nil || resp == nil || resp.StatusCode != tc.status {
			t.Fatalf("%s: err=%v resp=%v", name, err, resp)
		}
	}
	// A node token is not an MCP client credential.
	assertStatus(t, f.srv.URL, token, "", http.StatusUnauthorized)
	// The hello must match the token binding.
	for name, h := range map[string]gateway.Frame{
		"other node":  hello("other", "paper"),
		"other acct":  hello("edge", "hedge"),
		"no accounts": hello("edge"),
	} {
		node := f.join(t, token, h, nil)
		select {
		case bye := <-node.byes:
			if bye.Code != "rejected" {
				t.Fatalf("%s: bye %+v", name, bye)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("%s: connection was accepted", name)
		}
	}
	session := connect(t, f.srv.URL, clientToken)
	if nodeEntry(t, session, "edge")["online"] != false {
		t.Fatal("a rejected hello registered the node")
	}
}

func TestStaticNodeSecretCannotRegister(t *testing.T) {
	t.Setenv("EAST_NODE_TOKEN", eastSecret)
	f := newLinkFixture(t, map[string]any{"nodes": []map[string]any{{"id": "east", "url": "http://127.0.0.1:29999", "token_env": "EAST_NODE_TOKEN"}}},
		fleetToken(clientToken, "alice", time.Hour, map[string][]string{"east": {"paper"}}, nil))
	f.start(t)
	if _, resp, err := dialRaw(t, f.wsURL(), eastSecret, nil); err == nil || resp == nil || resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("a static node credential registered: %v", err)
	}
	// A registered node may not shadow a statically configured node ID.
	f.issue(t, "east", "", "", "paper")
	if _, err := gateway.Load(f.conf); err == nil {
		t.Fatal("gateway accepted a registered node that collides with a static node")
	}
}

func fleetNode(t *testing.T, f *linkFixture, id, account string, data any) *fakeNode {
	t.Helper()
	token := f.issue(t, id, strings.ToUpper(id), "", account)
	return f.join(t, token, hello(id, account), func(r gateway.Frame) *gateway.Frame { return okReply(r, data) })
}

func TestFleetToolsReportPartialResults(t *testing.T) {
	grants := map[string][]string{"a": {"x"}, "b": {"y"}, "c": {"z"}}
	f := newLinkFixture(t, nil, fleetToken(clientToken, "alice", time.Hour, grants, nil))
	f.start(t)
	fleetNode(t, f, "a", "x", map[string]any{"equity": 10})
	fleetNode(t, f, "b", "y", map[string]any{"equity": 20})
	f.issue(t, "c", "", "", "z") // never connects
	session := connect(t, f.srv.URL, clientToken)
	for _, tool := range []string{"get_fleet_overview", "get_fleet_risk", "list_fleet_orders"} {
		out, failed := callRaw(t, session, tool, nil)
		if failed {
			t.Fatalf("%s failed: %v", tool, out)
		}
		data := out["data"].(map[string]any)
		nodes := data["nodes"].([]any)
		if data["partial"] != true || len(nodes) != 3 {
			t.Fatalf("%s: expected three entries with partial=true: %v", tool, data)
		}
		for _, item := range nodes {
			entry := item.(map[string]any)
			offline := entry["node"] == "c"
			if offline != (entry["online"] == false) || offline != (entry["error"] != nil) || !offline && entry["data"] == nil {
				t.Fatalf("%s: unexpected entry %v", tool, entry)
			}
			if offline && entry["error"].(map[string]any)["retryable"] != true {
				t.Fatalf("%s: offline error must be retryable: %v", tool, entry)
			}
		}
	}
	out, _ := callRaw(t, session, "get_fleet_overview", map[string]any{"nodes": []string{"a", "b"}})
	if out["data"].(map[string]any)["partial"] != false {
		t.Fatalf("healthy subset reported partial: %v", out)
	}
	if out, failed := callRaw(t, session, "get_fleet_overview", map[string]any{"nodes": []string{"zzz"}}); !failed || errStage(out) != "authorization" {
		t.Fatalf("an unauthorized subset must be refused: %v", out)
	}
}

func TestFleetFanOutHonorsNodeConcurrencySlots(t *testing.T) {
	f := newLinkFixture(t, nil, fleetToken(clientToken, "alice", time.Hour, map[string][]string{"a": {"x"}}, nil))
	f.start(t)
	token := f.issue(t, "a", "", "", "x")
	var active, peak atomic.Int64
	h := hello("a", "x")
	h.MaxInflight = 1
	f.join(t, token, h, func(r gateway.Frame) *gateway.Frame {
		cur := active.Add(1)
		for p := peak.Load(); cur > p && !peak.CompareAndSwap(p, cur); p = peak.Load() {
		}
		time.Sleep(50 * time.Millisecond)
		active.Add(-1)
		return okReply(r, map[string]any{})
	})
	session := connect(t, f.srv.URL, clientToken)
	var wg sync.WaitGroup
	var busy atomic.Int64
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, _ := read(t.Context(), session, "get_risk_summary", map[string]any{"node": "a", "account": "x"})
			if r.Error != nil && r.Error.Code == mcp.CodeRateLimited {
				busy.Add(1)
			}
		}()
	}
	wg.Wait()
	if peak.Load() > 1 || busy.Load() == 0 {
		t.Fatalf("one-slot node saw %d concurrent calls and %d busy replies", peak.Load(), busy.Load())
	}
}

func writerGrants(actions ...string) fleetGrant {
	return fleetToken(writerToken, "agent", time.Hour, map[string][]string{"edge": {"paper"}, "pull": {"paper"}},
		map[string][]string{"edge": actions})
}

func TestWriteForwardingFilesRequestsOnly(t *testing.T) {
	f := newLinkFixture(t, nil, writerGrants("set_trading_switch", "close_order"),
		fleetToken(clientToken, "reader", time.Hour, map[string][]string{"edge": {"paper"}}, nil))
	f.start(t)
	token := f.issue(t, "edge", "Edge", "https://bot.example.net", "paper")
	node := f.join(t, token, hello("edge", "paper"), func(r gateway.Frame) *gateway.Frame {
		if r.Name == "close_order" {
			return &gateway.Frame{Type: gateway.FrameRes, ID: r.ID, Status: 200, Body: json.RawMessage(
				`{"error":{"code":"forbidden","stage":"authorization","field":"action","reason":"action is not allowlisted for this principal and account"}}`)}
		}
		return okReply(r, map[string]any{"approval_id": "abc", "approval_url": "/dash/approvals?id=abc", "status": "pending", "confirmation_required": true})
	})
	writer := connect(t, f.srv.URL, writerToken)
	tools, _ := writer.ListTools(t.Context(), nil)
	names := map[string]bool{}
	for _, tool := range tools.Tools {
		names[tool.Name] = true
	}
	for _, forbidden := range []string{"approve_operation", "reject_operation", "execute_operation", "reset_kill_switch", "approve", "reject"} {
		if names[forbidden] {
			t.Fatalf("gateway exposes %s", forbidden)
		}
	}
	if !names["set_trading_switch"] || !names["get_operation"] || !names["list_nodes"] {
		t.Fatalf("write tools missing for a write token: %v", names)
	}
	reader := connect(t, f.srv.URL, clientToken)
	readerTools, _ := reader.ListTools(t.Context(), nil)
	for _, tool := range readerTools.Tools {
		if tool.Name == "set_trading_switch" {
			t.Fatal("read-only token sees write tools")
		}
	}
	if out, failed := callRaw(t, reader, "set_trading_switch", map[string]any{"node": "edge", "account": "paper", "idempotency_key": "k", "enabled": true}); !failed {
		t.Fatalf("read-only token reached a write tool: %v", out)
	}
	if entry := nodeEntry(t, writer, "edge"); fmt.Sprint(entry["write_actions"]) != "[close_order set_trading_switch]" {
		t.Fatalf("list_nodes must show granted write actions: %v", entry)
	}

	args := map[string]any{"node": "edge", "account": "paper", "idempotency_key": "key-1", "enabled": false, "disable_hours": 2}
	out, failed := callRaw(t, writer, "set_trading_switch", args)
	if failed {
		t.Fatalf("write failed: %v", out)
	}
	data := out["data"].(map[string]any)["data"].(map[string]any)
	if data["approval_url"] != "https://bot.example.net/dash/approvals?id=abc" || !strings.Contains(fmt.Sprint(data["approval_notice"]), "administrator") {
		t.Fatalf("approval link was not rewritten to the robot dashboard: %v", data)
	}
	frame := <-node.reqs
	var forwarded map[string]any
	_ = json.Unmarshal(frame.Arguments, &forwarded)
	if !frame.Write || frame.Name != "set_trading_switch" || frame.Subject != "agent" || frame.Nonce == "" || frame.TS == 0 ||
		forwarded["idempotency_key"] != "key-1" || forwarded["node"] != nil || forwarded["account"] != nil {
		t.Fatalf("unexpected forwarded frame: %+v %v", frame, forwarded)
	}

	// The node's own policy verdict is surfaced as a tool error.
	out, failed = callRaw(t, writer, "close_order", map[string]any{"node": "edge", "account": "paper", "idempotency_key": "key-2", "order_id": 7})
	if !failed || errStage(out) != "authorization" || !strings.Contains(fmt.Sprint(out["error"]), "allowlisted") {
		t.Fatalf("expected the node verdict: %v", out)
	}

	// Rejected locally: ungranted actions, a confirmation claim, other accounts and static nodes.
	before := len(node.reqs)
	for name, tc := range map[string]struct {
		tool  string
		args  map[string]any
		stage string
	}{
		"ungranted":    {"force_enter", map[string]any{"node": "edge", "account": "paper", "idempotency_key": "k", "pair": "BTC/USDT", "tf": "1m", "strategy": "s", "side": "long", "cost": 1}, "authorization"},
		"confirm":      {"set_trading_switch", map[string]any{"node": "edge", "account": "paper", "idempotency_key": "k", "enabled": true, "confirm": true}, "confirmation"},
		"other acct":   {"set_trading_switch", map[string]any{"node": "edge", "account": "hedge", "idempotency_key": "k", "enabled": true}, "authorization"},
		"static node":  {"set_trading_switch", map[string]any{"node": "pull", "account": "paper", "idempotency_key": "k", "enabled": true}, "authorization"},
		"kill switch":  {"trip_kill_switch", map[string]any{"node": "edge", "account": "paper"}, "authorization"},
		"undeclared":   {"get_operation", map[string]any{"node": "pull", "account": "paper", "id": "x"}, "authorization"},
		"unknown node": {"get_operation", map[string]any{"node": "nope", "account": "paper", "id": "x"}, "authorization"},
	} {
		out, failed := callRaw(t, writer, tc.tool, tc.args)
		if !failed || errStage(out) != tc.stage {
			t.Fatalf("%s: expected stage %s, got %v", name, tc.stage, out)
		}
	}
	if len(node.reqs) != before {
		t.Fatal("a refused write was forwarded")
	}
	// Reading your own operations is implied by any write grant.
	if out, failed := callRaw(t, writer, "list_operations", map[string]any{"node": "edge", "account": "paper"}); failed {
		t.Fatalf("list_operations: %v", out)
	}
}

func TestWriteTimeoutAndNodeDeclaredActions(t *testing.T) {
	f := newLinkFixture(t, nil, fleetToken(writerToken, "agent", time.Hour, map[string][]string{"edge": {"paper"}},
		map[string][]string{"edge": {"set_trading_switch", "force_enter"}}))
	f.start(t)
	token := f.issue(t, "edge", "", "", "paper")
	f.join(t, token, hello("edge", "paper"), func(r gateway.Frame) *gateway.Frame { return okReply(r, map[string]any{}) })
	writer := connect(t, f.srv.URL, writerToken)
	// The node did not declare force_enter, so the gateway does not even try.
	out, failed := callRaw(t, writer, "force_enter", map[string]any{"node": "edge", "account": "paper", "idempotency_key": "k",
		"pair": "BTC/USDT", "tf": "1m", "strategy": "s", "side": "long", "cost": 10})
	if !failed || errStage(out) != "authorization" {
		t.Fatalf("expected a refusal for an undeclared action: %v", out)
	}
}

func TestPairingTokensAndExchange(t *testing.T) {
	dir := t.TempDir()
	extra := map[string]any{"pairing_file": filepath.Join(dir, "pairing.json"), "public_url": "https://gw.example.net", "admin_token_env": "GW_ADMIN"}
	t.Setenv("GW_ADMIN", adminToken)
	f := newLinkFixture(t, extra)
	f.start(t)
	f.issue(t, "edge", "", "", "paper")
	f.issue(t, "other", "", "", "x")
	post := func(path, token string, body any) (*http.Response, map[string]any) {
		raw, _ := json.Marshal(body)
		req, _ := http.NewRequest(http.MethodPost, f.srv.URL+path, strings.NewReader(string(raw)))
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		var out map[string]any
		_ = json.NewDecoder(res.Body).Decode(&out)
		return res, out
	}
	if res, _ := post(gateway.CodePath, "", map[string]any{"level": "read"}); res.StatusCode != http.StatusUnauthorized {
		t.Fatalf("anonymous code request: %d", res.StatusCode)
	}
	if res, _ := post(gateway.CodePath, clientToken, map[string]any{"level": "read"}); res.StatusCode != http.StatusUnauthorized {
		t.Fatalf("client token minted a code: %d", res.StatusCode)
	}
	res, code := post(gateway.CodePath, adminToken, map[string]any{"level": "operate", "client": "claude-code", "scope": []string{"edge"}, "ttl_hours": 48})
	if res.StatusCode != http.StatusBadRequest {
		t.Fatalf("operate tokens above the policy cap must be refused: %d %v", res.StatusCode, code)
	}
	res, code = post(gateway.CodePath, adminToken, map[string]any{"level": "operate", "client": "claude-code", "scope": []string{"edge"}})
	if res.StatusCode != http.StatusOK || code["server_name"] != "banbot-fleet" || code["url"] != "https://gw.example.net"+mcp.HTTPPath ||
		!strings.Contains(fmt.Sprint(code["prompt"]), fmt.Sprint(code["code"])) {
		t.Fatalf("unexpected code response: %d %v", res.StatusCode, code)
	}
	res, exchanged := post(gateway.ExchangePath, "", map[string]any{"code": code["code"]})
	if res.StatusCode != http.StatusOK {
		t.Fatalf("exchange: %d %v", res.StatusCode, exchanged)
	}
	secret := exchanged["auth"].(map[string]any)["token"].(string)
	if res, _ := post(gateway.ExchangePath, "", map[string]any{"code": code["code"]}); res.StatusCode == http.StatusOK {
		t.Fatal("a pairing code was redeemed twice")
	}
	session := connect(t, f.srv.URL, secret)
	out, failed := callRaw(t, session, "list_nodes", nil)
	if failed {
		t.Fatal(out)
	}
	items := out["data"].([]any)
	if len(items) != 1 || items[0].(map[string]any)["node"] != "edge" || fmt.Sprint(items[0].(map[string]any)["write_actions"]) == "[]" {
		t.Fatalf("scope or level mapping wrong: %v", items)
	}
	for _, a := range items[0].(map[string]any)["write_actions"].([]any) {
		if a == "force_enter" || a == "close_all_orders" {
			t.Fatalf("an operate token may not file %v", a)
		}
	}
	// Another node is outside the token's scope.
	if out, failed := callRaw(t, session, "get_balance", map[string]any{"node": "other", "account": "x"}); !failed || errStage(out) != "authorization" {
		t.Fatalf("scope escape: %v", out)
	}
	// A node token cannot be used as a fleet token, and vice versa.
	assertStatus(t, f.srv.URL, secret+"x", "", http.StatusUnauthorized)
}

func TestClientTokenLifetimeIsConfigurable(t *testing.T) {
	grants := map[string][]string{"edge": {"paper"}}
	long := fleetToken(clientToken, "alice", 48*time.Hour, grants, nil)
	f := newLinkFixture(t, nil, long)
	f.start(t) // max_token_hours is 72 in this fixture
	assertStatus(t, f.srv.URL, clientToken, "", http.StatusMethodNotAllowed)

	tooLong := fleetToken(clientToken, "alice", 80*time.Hour, grants, nil)
	writeJSON(t, f.clients, map[string]any{"tokens": []fleetGrant{tooLong}, "revoked_sha256": []string{}})
	assertStatus(t, f.srv.URL, clientToken, "", http.StatusUnauthorized)

	for hours, valid := range map[int]bool{720: true, 721: false, -1: false, 1: true} {
		g := newLinkFixture(t, map[string]any{"max_token_hours": hours})
		if _, err := gateway.Load(g.conf); (err == nil) != valid {
			t.Fatalf("max_token_hours=%d: err=%v", hours, err)
		}
	}
}

func TestNodeTokenIssueRevokeAndFileSeparation(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "nodes.json")
	token, err := gateway.IssueNodeToken(file, "edge", "Edge", "https://bot.example.net", []string{"paper"}, time.Hour)
	if err != nil || !strings.HasPrefix(token, gateway.NodeTokenPrefix) {
		t.Fatalf("issue: %q %v", token, err)
	}
	rawBytes, _ := os.ReadFile(file)
	raw := string(rawBytes)
	if strings.Contains(raw, token) || !strings.Contains(raw, fmt.Sprintf("%x", sha256.Sum256([]byte(token)))) {
		t.Fatal("the registry must hold only the digest")
	}
	for _, bad := range []struct {
		node, dash string
		accounts   []string
		ttl        time.Duration
	}{{"bad node", "", []string{"a"}, time.Hour}, {"n", "ftp://x", []string{"a"}, time.Hour}, {"n", "", nil, time.Hour},
		{"n", "", []string{"a"}, 400 * 24 * time.Hour}, {"n", "", []string{"a"}, 0}} {
		if _, err := gateway.IssueNodeToken(file, bad.node, "", bad.dash, bad.accounts, bad.ttl); err == nil {
			t.Fatalf("accepted %+v", bad)
		}
	}
	// Sharing a file between client and node tokens is a configuration error.
	cfg := filepath.Join(dir, "gw.json")
	writeJSON(t, cfg, map[string]any{"audience": audience, "token_file": file, "node_token_file": file})
	if _, err := gateway.Load(cfg); err == nil {
		t.Fatal("gateway accepted one file for both token kinds")
	}
}
