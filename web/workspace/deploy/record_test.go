package deploy

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const multiFixture = `name: deploy-multi1
env: dry_run
markets:
  crypto: {venue: binance, type: linear}
  us_stock: {data: eodhd, broker: alpaca, type: spot}
accounts:
  paper_crypto: {venue: binance}
  paper_stock: {venue: alpaca}
base_currency: USDT
wallet_amounts: {USDT: 1000, USD: 5000}
api_server: {enable: true, bind_ip: 127.0.0.1, port: 18795}
`

func journalName(parts ...string) string {
	raw, _ := json.Marshal(parts)
	return fmt.Sprintf("%x.json", sha256.Sum256(raw))
}

// A run has one section per market: its account follows the venue, and its journal candidates cover every
// settlement currency of the run (the robot names its journal after the currency its account settles in).
func TestDeploySectionsFollowMarketsAndVenues(t *testing.T) {
	sections, err := deploySections("multi1", 18795, []byte(multiFixture))
	if err != nil || len(sections) != 2 {
		t.Fatalf("%+v %v", sections, err)
	}
	crypto, stock := sections[0], sections[1]
	if crypto.Label != "crypto" || crypto.Account != "paper_crypto" || crypto.Venue != "binance" || crypto.Type != "linear" ||
		stock.Label != "us_stock" || stock.Account != "paper_stock" || stock.Venue != "alpaca" || stock.Type != "spot" {
		t.Fatalf("sections %+v", sections)
	}
	for _, c := range []struct {
		section  RecordMarket
		venue    string
		typ, acc string
	}{{crypto, "binance", "linear", "paper_crypto"}, {stock, "alpaca", "spot", "paper_stock"}} {
		for _, currency := range []string{"USDT", "USD"} {
			want := journalName("deploy-multi1", "dry_run", c.venue+"/"+c.typ+"/dry_run", c.acc, currency)
			found := false
			for _, journal := range c.section.Journals {
				found = found || journal == want
			}
			if !found {
				t.Errorf("%s: journal for %s not among the candidates", c.section.Label, currency)
			}
		}
	}
	for name, mutate := range map[string]func(string) string{
		"wrong run name": func(s string) string { return strings.Replace(s, "deploy-multi1", "deploy-other", 1) },
		"no account of venue": func(s string) string {
			return strings.Replace(s, "paper_stock: {venue: alpaca}", "paper_stock: {venue: kraken}", 1)
		},
		"live environment":    func(s string) string { return strings.Replace(s, "env: dry_run", "env: prod", 1) },
		"market without type": func(s string) string { return strings.Replace(s, "broker: alpaca, type: spot", "broker: alpaca", 1) },
		"port differs":        func(s string) string { return strings.Replace(s, "18795", "18796", 1) },
	} {
		if _, err := deploySections("multi1", 18795, []byte(mutate(multiFixture))); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
	// a single account without a venue trades the only market (the single-market shape)
	single := "name: deploy-s\nenv: dry_run\nmarkets:\n  m: {venue: binance, type: linear}\naccounts:\n  paper: {}\nbase_currency: USDT\napi_server: {enable: true, bind_ip: 127.0.0.1, port: 18797}\n"
	if got, err := deploySections("s", 18797, []byte(single)); err != nil || len(got) != 1 || got[0].Account != "paper" {
		t.Fatalf("%+v %v", got, err)
	}
}

// A run record written before runs spanned several markets (one account and one journal at the top) loads as one
// section; it is written back in the section shape only.
func TestLegacyRunRecordLoadsAsOneSection(t *testing.T) {
	base := t.TempDir()
	journal := journalName("deploy-old", "dry_run", "binance/linear/dry_run", "paper", "USDT")
	runDir := filepath.Join(base, "deploy", "runs", "old")
	if err := os.MkdirAll(runDir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(base, "deploy", "robot"), 0700); err != nil {
		t.Fatal(err)
	}
	legacy := fmt.Sprintf(`{"id":"old","account":"paper","status":"exited","journal":%q,"started_ms":1700000000000}`, journal)
	if err := os.WriteFile(filepath.Join(runDir, "result.json"), []byte(legacy), 0600); err != nil {
		t.Fatal(err)
	}
	var m Manager
	if err := m.Load(base); err != nil {
		t.Fatal(err)
	}
	run, err := m.Get("old")
	if err != nil || run.Status != "exited" || run.Account != "paper" || len(run.Markets) != 1 || run.Markets[0].Account != "paper" || run.Markets[0].Label != "" {
		t.Fatalf("legacy run = %+v, %v", run, err)
	}
	root, err := openDeployRoot(m.dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if !writeDeployRecord(root, m.runs["old"]) {
		t.Fatal("record not rewritten")
	}
	raw, err := os.ReadFile(filepath.Join(runDir, "result.json"))
	if err != nil || strings.Contains(string(raw), `"journal"`) || strings.Contains(string(raw), `"journals":[]`) || !strings.Contains(string(raw), `"markets"`) ||
		strings.Contains(string(raw), `"account":"paper","status"`) {
		t.Fatalf("rewritten record keeps the legacy shape: %s (%v)", raw, err)
	}
	// a corrupt section is refused
	for _, bad := range []string{
		`{"id":"old","status":"exited","markets":[],"started_ms":1}`,
		`{"id":"old","status":"exited","markets":[{"label":"a","account":"../x","journals":["` + journal + `"]}],"started_ms":1}`,
		`{"id":"old","status":"exited","markets":[{"label":"a","account":"p","journals":["nope"]}],"started_ms":1}`,
	} {
		if err := os.WriteFile(filepath.Join(runDir, "result.json"), []byte(bad), 0600); err != nil {
			t.Fatal(err)
		}
		var other Manager
		if err := other.Load(base); err != nil {
			t.Fatal(err)
		}
		if _, err := other.Get("old"); err == nil {
			t.Errorf("accepted record %s", bad)
		}
	}
}
