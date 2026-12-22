package config

import (
	"errors"
	"strings"
	"testing"
)

const maskSample = `# keep this comment
database:
  url: postgresql://u:pw-db-secret@h/db   # trailing note
accounts:
  a:
    prod: {api_key: key-flow-1, api_secret: "se,cret}-quoted", uid: my-uid}
    test:
      api_key: 'it''s-single'
      extra:
        pem: |
          line-one-secret
          line-two-secret
venues:
  binance:
    fees: {taker: 0.001}
rpc_channels:
  t:
    token: &tk token-anchored
    chat_id: -100123
x_copy: {token: *tk}
proxy: http://u:pw-proxy@127.0.0.1:1
env_only: {password: "${DB_PASS}", token: "${T:-token-default}"}
# api_secret: commented-out-secret
name: visible
`

func TestMaskConfigFileRoundTrip(t *testing.T) {
	shown := MaskConfigFile(maskSample)
	for _, secret := range []string{"pw-db-secret", "key-flow-1", "se,cret}-quoted", "it''s-single", "line-one-secret",
		"line-two-secret", "token-anchored", "-100123", "pw-proxy", "token-default", "commented-out-secret"} {
		if strings.Contains(shown, secret) {
			t.Fatalf("view exposes %q:\n%s", secret, shown)
		}
	}
	for _, kept := range []string{"# keep this comment", "# trailing note", "uid: my-uid", "taker: 0.001", "${DB_PASS}", "name: visible"} {
		if !strings.Contains(shown, kept) {
			t.Fatalf("view lost %q:\n%s", kept, shown)
		}
	}
	restored, err := RestoreConfigFile(shown, maskSample)
	if err != nil || restored != maskSample {
		t.Fatalf("restore = %v\n%s", err, restored)
	}
	// unrelated edits and re-quoted placeholders keep the credentials; a typed value replaces one
	edited := strings.Replace(strings.Replace(shown, "name: visible", "name: changed", 1), "key-flow-1", "", 1)
	marker := secretMarker("key-flow-1")
	edited = strings.Replace(edited, marker, `"`+marker+`"`, 1)
	if got, err := RestoreConfigFile(edited, maskSample); err != nil || got != strings.Replace(maskSample, "name: visible", "name: changed", 1) {
		t.Fatalf("restore edited = %v\n%s", err, got)
	}
	if got, err := RestoreConfigFile(strings.Replace(shown, marker, "new-key", 1), maskSample); err != nil || !strings.Contains(got, "api_key: new-key,") {
		t.Fatalf("replaced value = %v\n%s", err, got)
	}
}

func TestRestoreConfigFileRefusals(t *testing.T) {
	shown := MaskConfigFile(maskSample)
	marker := secretMarker("key-flow-1")
	for name, edited := range map[string]string{
		"unknown":          shown + "extra_key: <secret:0000000000000000>\n",
		"moved to a name":  strings.Replace(shown, "name: visible", "name: "+marker, 1),
		"redacted literal": shown + "other: <redacted>\n",
	} {
		current := maskSample
		if name == "redacted literal" {
			edited = strings.ReplaceAll(RedactConfigText(maskSample), SecretMarker, "")
		}
		if got, err := RestoreConfigFile(edited, current); !errors.Is(err, ErrSecretPlaceholder) {
			t.Errorf("%s: got %q, %v", name, got, err)
		}
	}
	// a document that does not parse is redacted as a whole and can not overwrite its credentials
	broken := "database:\n  url: postgresql://u:pw@h/db\n bad: [\n"
	if view := MaskConfigFile(broken); strings.Contains(view, "u:pw@") {
		t.Fatalf("broken document exposed: %s", view)
	} else if _, err := RestoreConfigFile(view, broken); !errors.Is(err, ErrSecretPlaceholder) {
		t.Fatalf("saved a redacted view over credentials: %v", err)
	}
}

func TestSecretStringsScrubFreeText(t *testing.T) {
	cfg := &Config{RPCChannels: map[string]map[string]interface{}{"t": {"token": "123456:telegram-token"}},
		Database: &DatabaseConfig{Url: "postgresql://u:db-pass@h/db"}}
	got := Scrub("Post https://api.telegram.org/bot123456:telegram-token/send failed; postgresql://u:db-pass@h/db", cfg.SecretStrings())
	if strings.Contains(got, "telegram-token") || strings.Contains(got, "db-pass") {
		t.Fatalf("scrubbed = %q", got)
	}
}
