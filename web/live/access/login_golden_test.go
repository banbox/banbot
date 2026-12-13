package access

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/web/live/common"
)

// The login reply is a stable contract of the site (bansite reads token): golden JSON, UPDATE_GOLDEN=1 rewrites it.
func TestLoginPayloadGolden(t *testing.T) {
	out := loginOut{SchemaVersion: common.SchemaLogin, Name: "bot1", Token: "jwt.token.value", Env: "prod",
		Markets:  []core.MarketRef{{Label: "crypto", Profile: "crypto", DataVenue: "binance", TradeVenue: "binance"}},
		Accounts: map[string]string{"acc": "admin"}}
	got, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	got = append(got, '\n')
	path := filepath.Join("testdata", "golden", "login.json")
	if os.Getenv("UPDATE_GOLDEN") == "1" {
		_ = os.MkdirAll(filepath.Dir(path), 0o755)
		if err := os.WriteFile(path, got, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil || string(got) != string(want) {
		t.Fatalf("login payload changed (err=%v):\n%s\nwant:\n%s", err, got, want)
	}
}
