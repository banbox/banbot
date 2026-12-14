package config

import (
	"strings"
	"testing"
)

const redactSample = `# worker config
database:
  url: postgres://admin:s3cretpw@db.internal:5432/bot   # the DSN
  sid_registry_url: ${SID_URL}
accounts:
  main:
    prod:
      api_key: AKIA-literal
      api_secret: ${MAIN_SECRET}
      uid: "12345"
    test:
      api_key: test-key
    rpc_channels:
      tg:
        type: telegram
        token: tg-literal-token
        chat_id: "-100777"
        name: ops
rpc_channels:
  hook:
    type: wxwork
    webhook: https://example.test/hook?key=abc
    url: https://example.test/x
    note: keep-me
mail:
  host: smtp.example.test
  password: mailpw
venues:
  okx:
    token: v-token
markets:
  spot:
    options:
      apiKey: market-key
    quote: USDT
signal_push:
  secret: push-secret
api_server:
  jwt_secret_key: jwt-literal
  users:
    - name: root
      pwd: hunter2
      pwd_hash: $2a$10$abcdef
  mcp:
    gateway_read:
      url: https://gw.example.test
llm_models:
  gpt:
    api_key: sk-literal
    model: gpt-x
custom_section:
  my_service_token: unknown-key-token
  client_secret_value: unknown-secret
  Passphrase: pp
  webhook_target: https://hooks.example.test/T000/B000/XXXX
  conn: mysql://root:rootpw@10.0.0.1:3306/x
  nested:
    - password: [a, b]
      access_key_id: AKID
  keep_env: ${SOME_ENV}
  api_key_env: BOT_API_KEY
  api_key_file: /run/secrets/key
  plain: value
  mixed_secret: pre-${PW}-post
  default_secret: ${PW:-fallbackpw}
`

func TestRedactConfigTextHidesEveryCredential(t *testing.T) {
	out := RedactConfigText(redactSample)
	for _, leak := range []string{
		"s3cretpw", "AKIA-literal", "test-key", "tg-literal-token", "-100777", "example.test/hook", "key=abc", "example.test/x",
		"smtp.example.test", "mailpw", "v-token", "market-key", "push-secret", "jwt-literal", "hunter2", "$2a$10", "gw.example.test",
		"sk-literal", "unknown-key-token", "unknown-secret", "hooks.example.test", "rootpw", "AKID", "fallbackpw", "pre-", "-post",
		"db.internal",
	} {
		if strings.Contains(out, leak) {
			t.Errorf("the redacted text still contains %q:\n%s", leak, out)
		}
	}
	// what is not secret stays, comments and placeholders included
	for _, keep := range []string{"# worker config", "type: telegram", "name: ops", "note: keep-me", "model: gpt-x", "quote: USDT",
		"${SID_URL}", "${MAIN_SECRET}", "${SOME_ENV}", "api_key_env: BOT_API_KEY", "api_key_file: /run/secrets/key", "plain: value",
		"host:", "${PW}", "${PW:-<redacted>}", "name: root"} {
		if !strings.Contains(out, keep) {
			t.Errorf("the redacted text lost %q:\n%s", keep, out)
		}
	}
	if !strings.Contains(out, "<redacted>") {
		t.Fatal("nothing was redacted")
	}
	// redaction is idempotent
	if again := RedactConfigText(out); again != out {
		t.Errorf("redacting twice changed the text:\n%s\n---\n%s", out, again)
	}
}

// Input that fails validation (unknown keys, wrong types) still parses as YAML and is redacted; input that does not
// parse falls back to a line pass.
func TestRedactConfigTextInvalidInput(t *testing.T) {
	invalid := "database:\n  url: postgres://u:pw123@h/db\nrun_policy: not-a-list\nunknown_thing:\n  secret_key: abc\n  x: 1\n"
	out := RedactConfigText(invalid)
	if strings.Contains(out, "pw123") || strings.Contains(out, "abc") || !strings.Contains(out, "run_policy: not-a-list") {
		t.Errorf("invalid-but-parseable input: %s", out)
	}
	broken := "database:\n  url: postgres://u:pw123@h/db\n\tbad: [unterminated\napi_key: AKIA1\n  - token: tok-1\nnote: ok\nwebhook: https://h.test/hook\n"
	out = RedactConfigText(broken)
	for _, leak := range []string{"pw123", "AKIA1", "tok-1", "h.test/hook"} {
		if strings.Contains(out, leak) {
			t.Errorf("fallback leaked %q:\n%s", leak, out)
		}
	}
	if !strings.Contains(out, "note: ok") {
		t.Errorf("fallback damaged plain lines:\n%s", out)
	}
	if got := RedactConfigText(""); got != "" {
		t.Errorf("empty text: %q", got)
	}
}
