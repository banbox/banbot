package mcp

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// The status of one initialize-shaped POST with the given headers; the peer is loopback unless remote is set.
func credentialStatus(h http.Handler, remote bool, headers ...[2]string) int {
	r := httptest.NewRequest(http.MethodPost, HTTPPath, strings.NewReader(`{}`))
	r.RemoteAddr = "127.0.0.1:4000"
	if remote {
		r.RemoteAddr = "203.0.113.9:4000"
	}
	for _, header := range headers {
		r.Header.Add(header[0], header[1])
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w.Code
}

func TestPresentedCredentialNeverFallsBackToAnonymous(t *testing.T) {
	verify := func(secret string) (Level, bool) {
		switch secret {
		case "bbk_read":
			return Read, true
		case "bbk_operate":
			return Operate, true
		}
		return Read, false
	}
	basic := func(user, password string) string {
		r := &http.Request{Header: http.Header{}}
		r.SetBasicAuth(user, password)
		return r.Header.Get("Authorization")
	}
	bad := [][][2]string{
		{{"Authorization", "Bearer nonsense"}},
		{{"Authorization", "Bearer ${BANBOT_MCP_TOKEN}"}},
		{{"Authorization", "Bearer "}},
		{{"Authorization", "Bearer"}},
		{{"Authorization", ""}},
		{{"Authorization", "Bearer tk_wrong"}},
		{{"Authorization", "bbk_read"}},
		{{"Authorization", "Bearer bbk_revoked"}},
		{{"Authorization", basic("banbot", "wrong")}},
		{{"Authorization", "Bearer bbk_read"}, {"Authorization", "Bearer bbk_read"}},
		{{"X-Authorization", "Bearer nonsense"}},
		{{"X-Authorization", "Bearer bbk_read"}},
		{{"Authorization", "Bearer bbk_read"}, {"X-Authorization", "Bearer x"}},
	}
	for _, password := range []string{"", "pw"} {
		h := testRegistry().LocalHTTPWithTokens(Operate, password, nil, verify)
		for _, headers := range bad {
			for _, remote := range []bool{false, true} {
				if code := credentialStatus(h, remote, headers...); code != http.StatusUnauthorized {
					t.Errorf("password=%q remote=%v %v: got %d, want 401", password, remote, headers, code)
				}
			}
		}
		for _, key := range []string{"bbk_read", "bbk_operate"} {
			for _, remote := range []bool{false, true} {
				if code := credentialStatus(h, remote, [2]string{"Authorization", "Bearer " + key}); code == http.StatusUnauthorized {
					t.Errorf("password=%q remote=%v: valid %s rejected", password, remote, key)
				}
			}
		}
	}
	open := testRegistry().LocalHTTPWithTokens(Operate, "", nil, verify)
	if code := credentialStatus(open, false); code == http.StatusUnauthorized {
		t.Error("anonymous loopback must keep working without a password")
	}
	if code := credentialStatus(open, true); code != http.StatusUnauthorized {
		t.Errorf("anonymous remote got %d", code)
	}
	// Without a password there is nothing a Basic login could be checked against.
	if code := credentialStatus(open, false, [2]string{"Authorization", basic("banbot", "")}); code != http.StatusUnauthorized {
		t.Errorf("basic without a password got %d", code)
	}
	// A server without a key verifier cannot verify a key either.
	if code := credentialStatus(testRegistry().HTTP(Operate, ""), false, [2]string{"Authorization", "Bearer bbk_read"}); code != http.StatusUnauthorized {
		t.Errorf("unverifiable key got %d", code)
	}
	secured := testRegistry().LocalHTTPWithTokens(Operate, "pw", nil, verify)
	if code := credentialStatus(secured, true, [2]string{"Authorization", basic("banbot", "pw")}); code == http.StatusUnauthorized {
		t.Error("password login rejected")
	}
}
