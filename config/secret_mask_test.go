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

// Option values are masked by editors and redaction whatever their key, but only credential keys are replaced
// in free text: `linear` or `isolated` must stay readable in log lines.
func TestSecretStringsKeepsOrdinaryVenueOptions(t *testing.T) {
	cfg := &Config{
		Venues:      map[string]map[string]interface{}{"binance": {"market_type": "linear", "ApiKey": "venue-api-key-1", "username": "trader-login", "nested": map[string]interface{}{"refresh_token": "venue-refresh-1"}}},
		Markets:     map[string]*MarketConfig{"crypto": {Options: map[string]interface{}{"margin_mode": "isolated", "SignerKey": "signer-key-value", "proxy": "http://u:proxy-pass@127.0.0.1:1"}}},
		RPCChannels: map[string]map[string]interface{}{"t": {"chat_id": 123456789}},
		Accounts:    map[string]*AccountConfig{"a": {Prod: &ApiSecretConfig{APIKey: "account-api-key", UID: "account-uid-1"}}},
	}
	got := Scrub("linear isolated account-uid-1 venue-api-key-1 trader-login venue-refresh-1 signer-key-value "+
		"123456789 account-api-key http://u:proxy-pass@127.0.0.1:1", cfg.SecretStrings())
	for _, keep := range []string{"linear", "isolated", "account-uid-1"} {
		if !strings.Contains(got, keep) {
			t.Errorf("%q was masked: %s", keep, got)
		}
	}
	for _, leak := range []string{"venue-api-key-1", "trader-login", "venue-refresh-1", "signer-key-value", "proxy-pass", "123456789", "account-api-key"} {
		if strings.Contains(got, leak) {
			t.Errorf("%q left in: %s", leak, got)
		}
	}
}

func TestSecretKeyCoversHeaderAndCredentialNames(t *testing.T) {
	for _, key := range []string{"cookie", "Set-Cookie", "Authorization", "credential", "ApiSecret", "app_key", "Creds", "SignerKey", "PassPhrase"} {
		if !SecretKey(key) {
			t.Errorf("%s is not treated as a credential", key)
		}
	}
	for _, key := range []string{"site_key", "secret_env", "token_file", "credit_limit", "market_type", "key"} {
		if SecretKey(key) {
			t.Errorf("%s is treated as a credential", key)
		}
	}
	masked, err := MaskSecrets("notes:\n  cookie: session-value-1\n", func(string) string { return "X" })
	if err != nil || strings.Contains(masked, "session-value-1") {
		t.Fatalf("editor view = %q, %v", masked, err)
	}
}

// A result directory keeps no credential, including those Desensitize has no typed field for, and drops their
// keys so that replaying the file does not override the local value with a placeholder.
func TestSnapshotYAMLRemovesEveryCredential(t *testing.T) {
	cfg := &Config{
		StakeAmount: 100,
		Database:    &DatabaseConfig{Url: "postgresql://u:db-pass@h/db", IlpAddr: "http::addr=h:9000;username=u;password=ilp-pass;"},
		Policies: []*RunPolicyConfig{{Name: "x", Universe: &UniverseConfig{Args: map[string]any{
			"api_key": "universe-key-1", "endpoint": "https://user:url-pass@feed.example/v1", "plain": "keep-me",
			"query": "https://feed.example/v1?token=query-token",
		}}}},
	}
	data, err := cfg.SnapshotYAML()
	if err != nil {
		t.Fatal(err)
	}
	text := string(data)
	for _, leak := range []string{"db-pass", "ilp-pass", "universe-key-1", "url-pass", "query-token", "<redacted>"} {
		if strings.Contains(text, leak) {
			t.Errorf("%q in snapshot:\n%s", leak, text)
		}
	}
	for _, keep := range []string{"keep-me", "stake_amount: 100", "name: x"} {
		if !strings.Contains(text, keep) {
			t.Errorf("%q missing from snapshot:\n%s", keep, text)
		}
	}
	if view := RedactConfigText(text); !strings.Contains(view, "keep-me") {
		t.Errorf("redaction of a snapshot: %s", view)
	}
}
