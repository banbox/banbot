package connect

import (
	"errors"
	"net/http"
	"testing"

	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/mcp/pairing"
)

func newTestService(t *testing.T) *Service {
	dir := t.TempDir()
	return New(func() string { return dir })
}

func TestServiceIssuesListsAndRevokesByOwner(t *testing.T) {
	svc := newTestService(t)
	creator := pairing.Creator{Name: "alice", Human: true, MaxLevel: pairing.LevelOperate}
	issue := Issue{Audience: pairing.AudienceLive, Creator: creator, Request: pairing.CodeRequest{Level: "read", Client: "claude-code"},
		Scope: []string{"acc"}, Account: "acc", ServerName: "banbot-live-acc", URL: "http://127.0.0.1:8000/api/mcp",
		DefaultLabel: "acc", ExchangeBase: "http://127.0.0.1:8000"}
	resp, err := svc.Code(issue)
	if err != nil || resp.Code == "" || resp.Role != pairing.AudienceLive || resp.Prompt == "" {
		t.Fatalf("code = %+v, %v", resp, err)
	}
	store, _ := svc.Store()
	exchanged, err := svc.Redeem(pairing.ExchangeRequest{Code: resp.Code}, "198.51.100.1")
	if err != nil || exchanged.Auth.Token == "" {
		t.Fatalf("exchange = %+v, %v", exchanged, err)
	}
	if _, err := store.Verify(exchanged.Auth.Token); err != nil {
		t.Fatal(err)
	}
	mine, err := svc.Tokens(pairing.AudienceLive, "alice")
	if err != nil || len(mine) != 1 {
		t.Fatalf("alice tokens = %v, %v", mine, err)
	}
	if other, _ := svc.Tokens(pairing.AudienceLive, "bob"); len(other) != 0 {
		t.Fatal("tokens leak across owners")
	}
	if research, _ := svc.Tokens(pairing.AudienceResearch, ""); len(research) != 0 {
		t.Fatal("tokens leak across audiences")
	}
	// Another owner cannot revoke the token: it does not exist for them.
	err = svc.Revoke(pairing.Creator{Name: "bob", Human: true}, pairing.AudienceLive, "bob", mine[0].ID)
	var failure *mcp.ToolError
	if !errors.As(err, &failure) || failure.Code != mcp.CodeNotFound {
		t.Fatalf("revoke by another owner = %v", err)
	}
	if err := svc.Revoke(pairing.Creator{Name: "alice", Human: true}, pairing.AudienceLive, "alice", mine[0].ID); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Verify(exchanged.Auth.Token); err == nil {
		t.Fatal("revoked token still verifies")
	}
	if err := svc.Revoke(creator, pairing.AudienceLive, "", " "); err == nil {
		t.Fatal("empty id accepted")
	}
}

func TestServiceErrorsShareTheAPIErrorTable(t *testing.T) {
	svc := newTestService(t)
	// A non-human creator is refused with the pairing status, expressed as the shared error.
	_, err := svc.Code(Issue{Audience: pairing.AudienceResearch, Creator: pairing.Creator{Name: "bot"}, Request: pairing.CodeRequest{}})
	var failure *mcp.ToolError
	if !errors.As(err, &failure) || failure.HTTPStatus() != http.StatusForbidden || failure.Code != mcp.CodeForbidden {
		t.Fatalf("non-human code = %v", err)
	}
	_, err = svc.Code(Issue{Audience: pairing.AudienceResearch, Request: pairing.CodeRequest{Level: "root"}})
	if !errors.As(err, &failure) || failure.Code != mcp.CodeInvalidArgument {
		t.Fatalf("bad level = %v", err)
	}
	if _, err := New(func() string { return "" }).Store(); !errors.As(err, &failure) || failure.Code != mcp.CodeUnavailable {
		t.Fatalf("missing data dir = %v", err)
	}
	limited := Error(&pairing.RateLimitError{RetryAfter: 3_000_000_000})
	if !errors.As(limited, &failure) || failure.HTTPStatus() != http.StatusTooManyRequests || failure.RetryAfterMS != 3000 {
		t.Fatalf("rate limit = %+v", failure)
	}
}
