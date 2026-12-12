package research

import (
	"strings"
	"testing"
)

func TestDraftSecretsRoundTrip(t *testing.T) {
	const raw = "accounts:\n  a:\n    api_secret: s3cret\nname: x\n"
	var cache DraftSecrets
	draft, fingerprint, err := cache.Redact([]byte(raw))
	if err != nil || fingerprint == nil {
		t.Fatal(draft, fingerprint, err)
	}
	if strings.Contains(string(draft), "s3cret") || !strings.Contains(string(draft), backtestMarker) {
		t.Fatalf("credential leaked or not replaced: %s", draft)
	}
	configs := map[string]string{configPath: string(draft)}
	if _, err := cache.Resolve(false, configs, nil); err == nil {
		t.Fatal("a cross-origin caller must not restore credentials")
	}
	restored, err := cache.Resolve(true, configs, nil)
	if err != nil || !restored || !strings.Contains(configs[configPath], "s3cret") {
		t.Fatalf("restored=%v err=%v config=%s", restored, err, configs[configPath])
	}
	moved := map[string]string{configPath: strings.Replace(string(draft), "api_secret", "other", 1)}
	if _, err := cache.Resolve(true, moved, nil); err == nil {
		t.Fatal("a placeholder moved to another location must be refused")
	}
}

func TestRestoreOptimizeRequiresOneInlineConfig(t *testing.T) {
	if err := RestoreOptimize(map[string]string{"other.yml": "a: 1"}, nil, []byte("a: 1\n")); err == nil {
		t.Fatal("expected a refusal without @config.yml")
	}
	source := []byte("database:\n  url: postgres://u:p@h/db\n")
	redacted, _, err := RedactOptimize(source)
	if err != nil {
		t.Fatal(err)
	}
	configs := map[string]string{configPath: string(redacted)}
	if err := RestoreOptimize(configs, nil, source); err != nil || !strings.Contains(configs[configPath], "u:p@h") {
		t.Fatalf("err=%v config=%s", err, configs[configPath])
	}
}

func TestParamsArgsCheck(t *testing.T) {
	ok := ParamsArgs{Configs: map[string]string{"config.yml": "a: 1"}, Paths: []string{"config.yml"}}
	if err := ok.Check(); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []ParamsArgs{
		{},
		{Configs: map[string]string{"../x.yml": ""}},
		{Configs: map[string]string{"a.txt": ""}},
		{Configs: map[string]string{"a.yml": ""}, Paths: []string{"b.yml"}},
	} {
		if err := bad.Check(); err == nil {
			t.Fatalf("%+v accepted", bad)
		}
	}
	if CheckJobID("short") == nil || CheckJobID("abcdefgh12") != nil {
		t.Fatal("job id shape")
	}
}
