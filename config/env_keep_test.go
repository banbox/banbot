package config

import (
	"strings"
	"testing"
)

// Every env_* issue and stored-snapshot warning names the field path; missing and disabled references also name the
// variable; none carries a value.
func TestEnvIssuesCarryFieldAndVariableNeverValues(t *testing.T) {
	t.Setenv("BB_SECRET_SET", "TOPSECRETVALUE")
	doc := "base_currency: '${BB_SET_ONE}'\naccounts: {a: {prod: {api_key: '${BB_SECRET_SET}', api_secret: '${BB_NOPE}'}}}\nmail: {host: 'ab${CD'}\n"
	cases := []struct {
		env  EnvPolicy
		code string
		vars []string // variables that must be named
	}{
		{EnvDisabled(), CodeEnvExpandDisabled, []string{"BB_SET_ONE", "BB_SECRET_SET", "BB_NOPE"}},
		{EnvAllow("BB_SECRET_SET"), CodeEnvVarMissing, []string{"BB_SET_ONE", "BB_NOPE"}},
	}
	for _, c := range cases {
		_, err := ParseSpec([]byte(doc), "e.yml", c.env)
		issues := IssuesOf(err)
		if len(issues) == 0 {
			t.Fatalf("%v: no issues: %v", c.code, err)
		}
		fields := map[string]bool{}
		for _, issue := range issues {
			if !strings.HasPrefix(issue.Code, "env_") || issue.Field == "" || !strings.Contains(issue.Message, issue.Field) ||
				strings.Contains(issue.Message, "TOPSECRETVALUE") {
				t.Errorf("bad issue %+v", issue)
			}
			if issue.Code == CodeEnvVarInvalid && issue.Field != "mail.host" {
				t.Errorf("invalid reference field: %+v", issue)
			}
			fields[issue.Field] = true
		}
		for _, f := range []string{"base_currency", "accounts.a.prod.api_secret", "mail.host"} {
			if !fields[f] {
				t.Errorf("%v: no issue for %s: %+v", c.code, f, issues)
			}
		}
		for _, v := range c.vars {
			if !strings.Contains(err.Error(), v) {
				t.Errorf("%v: variable %s is not named: %v", c.code, v, err)
			}
		}
	}
	// stored snapshots: the same text arrives as a warning
	_, warnings, err := ParseStored([]byte(doc), "task.yml", EnvDisabled())
	if err != nil {
		t.Fatal(err)
	}
	joined := strings.Join(warnings, "\n")
	for _, want := range []string{"base_currency", "BB_SET_ONE", "accounts.a.prod.api_secret", "BB_NOPE"} {
		if !strings.Contains(joined, want) {
			t.Errorf("warnings miss %q:\n%s", want, joined)
		}
	}
	if strings.Contains(joined, "TOPSECRETVALUE") {
		t.Errorf("warning leaks a value:\n%s", joined)
	}
}

func TestEnvKeepLiteralKeepsPlaceholdersAndIsNotRunnable(t *testing.T) {
	t.Setenv("BB_KEEP_SET", "TOPSECRETVALUE")
	doc := "base_currency: '${BB_KEEP_SET}'\nmail: {host: 'ab${CD', username: 'pre-${X:-d}-$${Y}'}\n" +
		"accounts: {a: {prod: {api_key: '${BB_KEEP_SET}', api_secret: '${BB_GONE}'}}}\nleverage: 3\n"
	spec, err := ParseSpec([]byte(doc), "e.yml", EnvKeepLiteral())
	if err != nil {
		t.Fatal(err)
	}
	cfg := spec.View()
	if cfg.BaseCurrency != "${BB_KEEP_SET}" || cfg.Accounts["a"].Prod.APIKey != "${BB_KEEP_SET}" ||
		cfg.Accounts["a"].Prod.APISecret != "${BB_GONE}" || cfg.Mail.Host != "ab${CD" || cfg.Mail.Username != "pre-${X:-d}-$${Y}" {
		t.Fatalf("text was not kept: %+v", cfg)
	}
	if !spec.EnvLiteral() {
		t.Fatal("EnvLiteral is not set")
	}
	if o, _ := spec.Origin("accounts.a.prod.api_key"); !o.Env {
		t.Errorf("a kept placeholder is marked as an environment reference: %+v", o)
	}
	// the written document keeps the placeholders (no "$${" escaping), so it redisplays as stored
	out, yerr := spec.EffectiveYAML(false)
	if yerr != nil || !strings.Contains(string(out), "${BB_GONE}") || strings.Contains(string(out), "$${BB_GONE}") ||
		strings.Contains(string(out), "TOPSECRETVALUE") {
		t.Fatalf("effective yaml: %v\n%s", yerr, out)
	}
	// it cannot run, however it is derived
	_, rerr := spec.ForRuntime()
	if issues := IssuesOf(rerr); len(issues) != 1 || issues[0].Code != CodeEnvLiteralNotRunnable {
		t.Fatalf("ForRuntime: %v", rerr)
	}
	if _, derr := spec.WithExecutionMode("paper", "test").ForRuntime(); derr == nil {
		t.Fatal("a derived spec became runnable")
	}
	// the same document under a disabled policy is still an error; a normal spec stays runnable
	if _, err := ParseSpec([]byte(doc), "e.yml", EnvDisabled()); err == nil {
		t.Fatal("disabled policy accepted references")
	}
	// a stored snapshot parses without warnings about references
	_, warnings, serr := ParseStored([]byte("base_currency: '${BB_X}'\n"), "task.yml", EnvKeepLiteral())
	if serr != nil || strings.Contains(strings.Join(warnings, "\n"), "env") {
		t.Fatalf("stored: %v %v", warnings, serr)
	}
}

func TestEnvKeepLiteralIsNotALiteralCredential(t *testing.T) {
	spec, err := LoadSpec(&LoadOptions{ConfigData: "base_currency: USDT\naccounts: {a: {prod: {api_key: '${K}', api_secret: real-literal}}}\n",
		NoDefault: true, UserLevel: true, Env: EnvKeepLiteral(), TimeRangeOptional: true}, false)
	if err != nil {
		t.Fatal(err)
	}
	var fields []string
	for _, issue := range spec.LayerIssues() {
		fields = append(fields, issue.Field)
	}
	if strings.Join(fields, ",") != "accounts.a.prod.api_secret" {
		t.Fatalf("only the literal credential is reported: %v", fields)
	}
}
