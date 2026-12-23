package setup

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/web/workspace/fail"
)

const loadable = `database: {url: "postgresql://u@127.0.0.1:1/x", db_type: timescale}
markets:
  crypto: {venue: binance, type: linear}
time_start: "20261001"
time_end: "20261222"
base_currency: USDT
`

func TestSaveYAMLRefusesWhatTheNextStartRejects(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.local.yml")
	if err := os.WriteFile(path, []byte(loadable), 0o600); err != nil {
		t.Fatal(err)
	}
	service := New(Deps{DataDir: func() string { return dir }})
	current, err := service.YAML("local")
	if err != nil {
		t.Fatal(err)
	}
	// a second market without a rule profile parses as YAML but stops the next start
	bad := strings.Replace(current.Data, "markets:\n", "markets:\n    spot: {venue: binance, type: spot}\n", 1)
	_, err = service.SaveYAML(SaveYAMLIn{File: "local", Content: bad, Digest: current.Digest})
	var refused *fail.Error
	if !errors.As(err, &refused) || !strings.Contains(refused.Fields["reason"], "profile") {
		t.Fatalf("unloadable edit: %v", err)
	}
	if raw, _ := os.ReadFile(path); string(raw) != loadable {
		t.Fatalf("file changed:\n%s", raw)
	}
	good := strings.Replace(current.Data, "markets:\n", "markets:\n    spot: {venue: binance, type: spot, profile: crypto}\n", 1)
	if _, err = service.SaveYAML(SaveYAMLIn{File: "local", Content: good, Digest: current.Digest}); err != nil {
		t.Fatal(err)
	}
}

// An incomplete configuration stays editable: the first setup saves it in steps.
func TestSaveYAMLAllowsIncompleteConfiguration(t *testing.T) {
	dir := t.TempDir()
	service := New(Deps{DataDir: func() string { return dir }})
	current, err := service.YAML("local")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = service.SaveYAML(SaveYAMLIn{File: "local", Content: "stake_amount: 10\n", Digest: current.Digest}); err != nil {
		t.Fatal(err)
	}
}
