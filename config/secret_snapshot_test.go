package config

import (
	"strings"
	"testing"
)

func TestSnapshotTextAndRestore(t *testing.T) {
	const full = `database:
  url: postgres://u:dbpass@h/db
  max_pool_size: 3
accounts:
  a:
    binance:
      prod: {api_key: top-key, api_secret: top-secret}
venues:
  binance:
    proxy: http://h:1
    fees: {linear: "0.001|0.002"}
run_policy:
  - name: x
    params: {a: 1}
    api_key: policy-key
env_ref: ${TOKEN}
`
	stored, changed, err := SnapshotText([]byte(full))
	if err != nil || !changed {
		t.Fatal(changed, err)
	}
	for _, secret := range []string{"dbpass", "top-secret", "policy-key", redactedValue} {
		if strings.Contains(string(stored), secret) {
			t.Fatalf("kept %s:\n%s", secret, stored)
		}
	}
	again, changed, err := SnapshotText(stored)
	if err != nil || changed || string(again) != string(stored) {
		t.Fatal("not idempotent", changed, err)
	}
	restored, err := RestoreSecrets(stored, []byte(full))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"dbpass", "policy-key", "http://h:1", "0.001|0.002", "${TOKEN}", "max_pool_size: 3"} {
		if !strings.Contains(string(restored), want) {
			t.Fatalf("lost %s:\n%s", want, restored)
		}
	}
	// nothing the snapshot lacked a section for, and no value it states, is taken from the source
	other := []byte("database:\n  max_pool_size: 9\n")
	got, err := RestoreSecrets(other, []byte(full))
	if err != nil || strings.Contains(string(got), "accounts") || !strings.Contains(string(got), "max_pool_size: 9") ||
		!strings.Contains(string(got), "dbpass") {
		t.Fatalf("%v:\n%s", err, got)
	}
	if got, err = RestoreSecrets([]byte("a: 1 # keep\n"), []byte(full)); err != nil || string(got) != "a: 1 # keep\n" {
		t.Fatalf("unchanged snapshot rewritten: %v %s", err, got)
	}
}
