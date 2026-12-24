package dev

import "testing"

// The address in links comes from the server's own listen settings; a wildcard is reached on loopback.
func TestSelfURL(t *testing.T) {
	for host, want := range map[string]string{
		"127.0.0.1": "http://127.0.0.1:8000", "0.0.0.0": "http://127.0.0.1:8000", "::": "http://127.0.0.1:8000",
		"[::1]": "http://[::1]:8000", "192.0.2.4": "http://192.0.2.4:8000", "": "http://127.0.0.1:8000",
	} {
		if got := selfURL(host, 8000); got != want {
			t.Errorf("selfURL(%q) = %s, want %s", host, got, want)
		}
	}
}
