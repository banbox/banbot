package config

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/banbox/banexg/errs"
)

const issueSecret = "SECRET_SENTINEL"

func issueCodes(issues []Issue) []string {
	codes := make([]string, len(issues))
	for i, issue := range issues {
		codes[i] = issue.Code + "@" + issue.Field
	}
	return codes
}

func TestIssuesFromLoadAndRules(t *testing.T) {
	for _, tc := range []struct {
		name, yaml string
		want       []string
	}{
		{"unknown keys are all reported", "bad_one: 1\nbad_two: 2\n", []string{"unknown_key@bad_one", "unknown_key@bad_two"}},
		{"nested unknown key", "database: {nope: 1}\n", []string{"unknown_key@database.nope"}},
		{"enum", "time_start: '20240101'\nenv: bogus\n", []string{"enum_invalid@env"}},
		{"type mismatch", "time_start: '20240101'\ndatabase: {max_pool_size: [1]}\n", []string{"invalid_value@database.max_pool_size"}},
		{"yaml syntax", "[" + issueSecret, []string{"yaml_syntax@"}},
		{"time range required", "run_policy: [{name: x}]\n", []string{"time_range_required@time_start"}},
		{"policy name", "time_start: '20240101'\nrun_policy: [{engine: factor}]\n", []string{"policy_name_required@run_policy[0].name"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := LoadSpec(&LoadOptions{ConfigData: tc.yaml, NoDefault: true}, false)
			if err == nil {
				t.Fatal("expected an error")
			}
			issues := IssuesOf(err)
			if got := issueCodes(issues); strings.Join(got, ",") != strings.Join(tc.want, ",") {
				t.Fatalf("issues = %v, want %v (err %v)", got, tc.want, err)
			}
			raw, _ := json.Marshal(issues)
			if strings.Contains(string(raw), issueSecret) {
				t.Fatalf("secret leaked into issues: %s", raw)
			}
			for _, issue := range issues {
				if issue.Severity != SeverityError {
					t.Fatalf("severity = %q", issue.Severity)
				}
			}
		})
	}
}

func TestMarketIssuesCarryTheFieldPath(t *testing.T) {
	cfg := &Config{Markets: map[string]*MarketConfig{"crypto": {Venue: "nopevenue"}}}
	err := cfg.NormalizeMarkets()
	issues := IssuesOf(err)
	if len(issues) != 1 || issues[0].Code != CodeVenueUnknown || issues[0].Field != "markets.crypto.venue" {
		t.Fatalf("issues = %+v", issues)
	}
	if err.Code == 0 {
		t.Fatal("the errs.Error code is lost")
	}
	cfg = &Config{}
	if issues = IssuesOf(cfg.NormalizeMarkets()); len(issues) != 1 || issues[0].Code != CodeMarketsRequired {
		t.Fatalf("issues = %+v", issues)
	}
}

func TestIssueOfFallbackScrubsSecrets(t *testing.T) {
	err := errs.NewMsg(-110, "dial postgresql://user:%s@db:5432/x failed; token %s", issueSecret, "tok123")
	issues := IssueOf(err, "preflight_failed", []string{"tok123"})
	raw, _ := json.Marshal(issues)
	if len(issues) != 1 || issues[0].Code != "preflight_failed" {
		t.Fatalf("issues = %+v", issues)
	}
	if strings.Contains(string(raw), issueSecret) || strings.Contains(string(raw), "tok123") {
		t.Fatalf("secret leaked: %s", raw)
	}
	if !errors.Is(err, err) || len(IssuesOf(errors.New("plain"))) != 0 {
		t.Fatal("plain errors carry no issues")
	}
}

func TestSpecSecretValues(t *testing.T) {
	spec, err := ParseSpec([]byte("database: {url: 'postgresql://u:"+issueSecret+"@h/db', db_type: postgres}\nbase_currency: USDT\n"), "c.yml", EnvExpandAll())
	if err != nil {
		t.Fatal(err)
	}
	secrets := spec.SecretValues()
	if len(secrets) == 0 || !strings.Contains(strings.Join(secrets, " "), issueSecret) {
		t.Fatalf("secrets = %v", secrets)
	}
	if got := Scrub("failed at "+secrets[0], secrets); strings.Contains(got, issueSecret) {
		t.Fatalf("scrub = %q", got)
	}
}

func TestRedactTextMasksConnectionStrings(t *testing.T) {
	got := RedactText("open postgres://admin:" + issueSecret + "@127.0.0.1:5432/db: refused; host=h password=" + issueSecret)
	if strings.Contains(got, issueSecret) || !strings.Contains(got, "refused") {
		t.Fatalf("redacted = %q", got)
	}
}
