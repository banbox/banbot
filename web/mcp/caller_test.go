package mcp

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"unicode/utf8"

	protocol "github.com/modelcontextprotocol/go-sdk/mcp"
)

type bearer string

func (b bearer) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+string(b))
	return http.DefaultTransport.RoundTrip(r)
}

// A tool learns who calls it: the label of the API key, else the name the client reports about itself.
func TestToolsSeeTheirCaller(t *testing.T) {
	seen := make(chan Caller, 1)
	r := NewRegistry("test", "UTC")
	Register(r, "who", "who", Read, func(ctx context.Context, _ struct{}, _ *Source) (any, error) {
		seen <- CallerFrom(ctx)
		return "ok", nil
	})
	r.SetKeyLabels(func(secret string) (string, bool) { return "Claude Code research", secret == "bbk_good" })
	server := httptest.NewServer(r.LocalHTTPWithTokens(Read, "", nil, func(secret string) (Level, bool) {
		return Read, secret == "bbk_good"
	}))
	defer server.Close()
	call := func(name string, client *http.Client) Caller {
		session, err := protocol.NewClient(&protocol.Implementation{Name: name}, nil).Connect(t.Context(),
			&protocol.StreamableClientTransport{Endpoint: server.URL + HTTPPath, HTTPClient: client}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer session.Close()
		if _, err := session.CallTool(t.Context(), &protocol.CallToolParams{Name: "who"}); err != nil {
			t.Fatal(err)
		}
		return <-seen
	}
	if got := call("impostor", &http.Client{Transport: bearer("bbk_good")}); got != (Caller{Name: "Claude Code research", Verified: true}) {
		t.Fatalf("key caller: %+v", got)
	}
	if got := call("my-agent", nil); got != (Caller{Name: "my-agent"}) {
		t.Fatalf("keyless caller: %+v", got)
	}
	got := call("bad\n\x07\u202ename "+strings.Repeat("x", 500), nil)
	if got.Verified || !strings.HasPrefix(got.Name, "badname x") || utf8.RuneCountInString(got.Name) > 64 {
		t.Fatalf("unbounded or unclean name: %q", got.Name)
	}
}
