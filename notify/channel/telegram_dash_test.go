package channel

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
)

func TestDashEndpoints(t *testing.T) {
	cases := []struct {
		apiURL, addr, wantURL, wantAddr string
		fail                            bool
	}{
		{"", "", defaultDashAPIURL, defaultDashAddr, false},
		{"http://127.0.0.1:5510/", "127.0.0.1:17788", "http://127.0.0.1:5510", "127.0.0.1:17788", false},
		{"http://127.0.0.1:5510", "", "", "", true},
		{"", "127.0.0.1:17788", "", "", true},
	}
	for _, c := range cases {
		u, a, err := dashEndpoints(c.apiURL, c.addr)
		if (err != nil) != c.fail || u != c.wantURL || a != c.wantAddr {
			t.Errorf("dashEndpoints(%q, %q) = %q, %q, %v", c.apiURL, c.addr, u, a, err)
		}
	}
}

// fakeSite serves the BanConn token API and listens for the BanConn connection.
func fakeSite(t *testing.T) (apiURL, dashAddr string, paths chan string, dialed chan struct{}) {
	paths, dialed = make(chan string, 4), make(chan struct{}, 4)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths <- r.URL.Path
		_, _ = io.WriteString(w, `{"success":true,"token":"0123456789abcdef0123456789abcdef"}`)
	}))
	t.Cleanup(srv.Close)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			t.Cleanup(func() { _ = conn.Close() })
			dialed <- struct{}{}
		}
	}()
	return srv.URL, ln.Addr().String(), paths, dialed
}

func expectTokenRequest(t *testing.T, paths chan string) {
	t.Helper()
	select {
	case p := <-paths:
		if p != "/api/banconn/token" {
			t.Fatalf("token path = %s", p)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the configured site was not asked for a BanConn key")
	}
}

func TestDashBotUsesConfiguredSite(t *testing.T) {
	apiURL, addr, paths, dialed := fakeSite(t)
	res, err := newTelegram("tg", map[string]interface{}{"type": "telegram", "api_url": apiURL, "dash_addr": addr},
		NewSession(nil, nil))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(res.Stop)
	expectTokenRequest(t, paths)
	select {
	case <-dialed:
	case <-time.After(5 * time.Second):
		t.Fatal("the configured BanConn address was not dialed")
	}
}

func TestSignalPushTokenFromConfiguredSite(t *testing.T) {
	apiURL, addr, paths, _ := fakeSite(t)
	key, err := signalTokenFetcher(&config.SignalPushConfig{APIURL: apiURL + "/", Addr: addr})("", "bot1_signal")
	if err != nil || key == "" {
		t.Fatalf("key = %q, err = %v", key, err)
	}
	expectTokenRequest(t, paths)
	_, err = signalTokenFetcher(&config.SignalPushConfig{APIURL: apiURL})("", "bot1_signal")
	if err == nil || !strings.Contains(err.Short(), "addr") {
		t.Fatalf("api_url without addr must be refused, got %v", err)
	}
}
