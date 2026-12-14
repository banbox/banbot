package research

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
)

// A configuration a request supplies must not read the server environment unless the operator opted in
// (web --env-expand): the reference is a typed error, and the value never reaches the message.
func TestLoadRunSpecDoesNotExpandRequestConfigurationByDefault(t *testing.T) {
	t.Setenv("W20_REQUEST_SECRET", "Zq9-leak-Xv7")
	dir := t.TempDir()
	path := filepath.Join(dir, "run.yml")
	doc := "base_currency: USDT\ntime_start: '20240101'\nmarkets: {crypto: {venue: binance, type: linear}}\n" +
		"run_policy: [{name: x}]\nbt_strict: '${W20_REQUEST_SECRET}'\n"
	if err := os.WriteFile(path, []byte(doc), 0o600); err != nil {
		t.Fatal(err)
	}
	_, _, _, err := LoadRunSpec(dir, config.EnvDisabled(), []string{path}, nil)
	issues := config.IssuesOf(err)
	if err == nil || len(issues) == 0 || issues[0].Code != config.CodeEnvExpandDisabled || strings.Contains(err.Error(), "Zq9-leak-Xv7") {
		t.Fatalf("request configuration must not expand by default: %v", err)
	}
	// with the operator's opt-in the same text expands; the failed rule (a bool field) must still not echo it
	_, _, _, err = LoadRunSpec(dir, config.EnvExpandAll(), []string{path}, nil)
	if err != nil && strings.Contains(err.Error(), "Zq9-leak-Xv7") {
		t.Fatalf("expanded value echoed: %v", err)
	}
}
