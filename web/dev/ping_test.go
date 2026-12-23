package dev

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestPingTellsTheDevServerFromABot(t *testing.T) {
	app := newDevHTTPApp("")
	regPing(app)
	req := httptest.NewRequest(http.MethodGet, "/api/ping", nil)
	req.Host = "localhost:8000"
	rsp, err := app.Test(req)
	if err != nil {
		t.Fatal(err)
	}
	defer rsp.Body.Close()
	var body struct{ Status string }
	if err := json.NewDecoder(rsp.Body).Decode(&body); err != nil || rsp.StatusCode != http.StatusOK || body.Status != "dev" {
		t.Fatalf("ping = %d %q, %v", rsp.StatusCode, body.Status, err)
	}
}
