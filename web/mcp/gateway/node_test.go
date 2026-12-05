package gateway

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/web/mcp"
)

func TestGatewayNodePreservesPerformanceLimitError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"error":{"code":"invalid_argument","stage":"read_limit","reason":"private diagnostic"}}`)
	}))
	defer srv.Close()
	t.Setenv("TEST_NODE_SECRET", "node_secret_0123456789_abcdefghijklmn")
	n, err := loadNode(nodeSettings{ID: "east", URL: srv.URL, TokenEnv: "TEST_NODE_SECRET"})
	if err != nil {
		t.Fatal(err)
	}
	result, err := n.read(t.Context(), tokenRecord{Subject: "reader"}, "paper", getPerformance, json.RawMessage("{}"))
	var failure *mcp.ToolError
	if !errors.As(err, &failure) || failure.Stage != "read_limit" || failure.Reason != PerformanceRowLimitError().Reason ||
		failure.Retryable || result.Data != nil {
		t.Fatalf("expected sanitized row limit error without data, got %+v, %+v", result, failure)
	}
}

func TestGatewayNodeRevocationInvalidatesGrantAndPendingReads(t *testing.T) {
	for _, status := range []int{http.StatusUnauthorized, http.StatusForbidden, http.StatusOK} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			var revoked, block atomic.Bool
			started := make(chan struct{}, 2)
			release := make(chan struct{})
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req ReadRequest
				if json.NewDecoder(r.Body).Decode(&req) != nil {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if r.Header.Get(SubjectHeader) == "reader" && r.Header.Get(AccountHeader) == "paper" {
					if revoked.Load() {
						if status == http.StatusOK {
							_, _ = io.WriteString(w, `{"error":{"code":"forbidden","stage":"execution"}}`)
						} else {
							w.WriteHeader(status)
						}
						return
					}
					if block.Load() && req.Name != "get_balance" {
						started <- struct{}{}
						select {
						case <-release:
						case <-r.Context().Done():
							return
						}
					}
				}
				if r.Header.Get(AuthorizeOnlyHeader) == "1" {
					w.Header().Set(AuthorizeOnlyHeader, "1")
					w.WriteHeader(http.StatusNoContent)
					return
				}
				_, _ = io.WriteString(w, `{"source":{},"data":{}}`)
			}))
			defer srv.Close()
			t.Setenv("TEST_NODE_SECRET", "node_secret_0123456789_abcdefghijklmn")
			ttl := 30000
			n, err := loadNode(nodeSettings{ID: "east", URL: srv.URL, TokenEnv: "TEST_NODE_SECRET", TimeoutMS: 5000, CacheTTLMS: &ttl})
			if err != nil {
				t.Fatal(err)
			}
			reader := tokenRecord{Digest: "first", Subject: "reader"}
			otherToken := tokenRecord{Digest: "second", Subject: "reader"}
			otherSubject := tokenRecord{Digest: "third", Subject: "other"}
			read := func(token tokenRecord, account, tool string) (response, error) {
				return n.read(t.Context(), token, account, tool, json.RawMessage("{}"))
			}
			assertRead := func(token tokenRecord, account, tool string, cached bool) {
				t.Helper()
				result, err := read(token, account, tool)
				if err != nil || result.Cached != cached {
					t.Fatalf("%s/%s/%s: cached=%v, err=%v", token.Subject, account, tool, result.Cached, err)
				}
			}
			assertDenied := func(err error) {
				t.Helper()
				var failure *mcp.ToolError
				if !errors.As(err, &failure) || failure.Stage != "authorization" {
					t.Fatalf("expected authorization failure, got %v", err)
				}
			}
			assertRead(reader, "paper", "get_balance", false)
			assertRead(otherToken, "paper", "get_bot_info", false)
			assertRead(reader, "hedge", "get_balance", false)
			assertRead(otherSubject, "paper", "get_balance", false)
			block.Store(true)
			pending := make(chan error, 2)
			// One old probe and one old full read finish after the denial and regrant.
			for _, tool := range []string{"get_bot_info", "get_exec_status"} {
				go func() {
					_, err := read(otherToken, "paper", tool)
					pending <- err
				}()
			}
			for range 2 {
				select {
				case <-started:
				case <-time.After(time.Second):
					t.Fatal("pending node read did not start")
				}
			}
			revoked.Store(true)
			_, err = read(reader, "paper", "get_balance")
			assertDenied(err)
			assertRead(reader, "hedge", "get_balance", true)
			assertRead(otherSubject, "paper", "get_balance", true)
			revoked.Store(false)
			block.Store(false)
			assertRead(reader, "paper", "get_balance", false)
			close(release)
			for range 2 {
				assertDenied(<-pending)
			}
			assertRead(otherToken, "paper", "get_bot_info", false)
			assertRead(otherToken, "paper", "get_exec_status", false)
			assertRead(reader, "paper", "get_balance", true)
		})
	}
}

func TestGatewayNodeCacheRequiresAuthorizationConfirmation(t *testing.T) {
	var status atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		switch code := status.Load(); code {
		case 0:
			_, _ = io.WriteString(w, `{"source":{},"data":{"value":1}}`)
		case http.StatusOK:
			_, _ = io.WriteString(w, `{"source":{},"data":{"value":2}}`)
		default:
			w.WriteHeader(int(code))
		}
	}))
	defer srv.Close()
	t.Setenv("TEST_NODE_SECRET", "node_secret_0123456789_abcdefghijklmn")
	n, err := loadNode(nodeSettings{ID: "east", URL: srv.URL, TokenEnv: "TEST_NODE_SECRET"})
	if err != nil {
		t.Fatal(err)
	}
	read := func() (response, error) {
		return n.read(t.Context(), tokenRecord{Subject: "reader"}, "paper", "get_balance", json.RawMessage("{}"))
	}
	for _, code := range []int{http.StatusServiceUnavailable, http.StatusNoContent, http.StatusTooManyRequests} {
		status.Store(0)
		if result, err := read(); err != nil || result.Cached || result.DataAt != nil {
			t.Fatalf("legacy read: %+v, %v", result, err)
		}
		status.Store(int32(code))
		var failure *mcp.ToolError
		wantStage := "unavailable"
		if code == http.StatusTooManyRequests {
			wantStage = "rate_limit"
		}
		if result, err := read(); !errors.As(err, &failure) || failure.Stage != wantStage || len(result.Data) != 0 {
			t.Fatalf("status %d: expected %s with no data, got %+v, %v", code, wantStage, result, err)
		}
	}
	status.Store(http.StatusOK)
	result, err := read()
	if err != nil || result.Cached || result.DataAt != nil || string(result.Data) != `{"value":2}` {
		t.Fatalf("legacy node did not return its fresh data: %+v, %v", result, err)
	}
}
