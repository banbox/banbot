package cmdkit

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"
	"github.com/spf13/cobra"
)

// A JSON query command that fails with a classified error answers the class the same failure has under
// `--error-format json`, with a fixed message that never quotes the error text (hosts, users, databases, paths).
func TestQueryErrorCarriesTheFatalClass(t *testing.T) {
	leaky := "failed to connect to `user=u database=db`: 192.0.2.1:5432 (secretpw@host): timeout"
	for _, tc := range []struct {
		name    string
		err     error
		code    string
		reason  string
		field   string
		message string // substring
	}{
		{"database section missing", errs.New(core.ErrBadConfig, config.NewIssue(config.CodeDatabaseRequired, "database", "database config is required")),
			"bad_config", "database_required", "database", "no database section"},
		{"config rule", errs.New(core.ErrBadConfig, config.NewIssue(config.CodeUnknownKey, "run_policy[0].bogus", "unknown key")),
			"bad_config", "unknown_key", "run_policy[0].bogus", "invalid or incomplete"},
		{"connection failed", errs.NewMsg(core.ErrDbConnFail, "%s", leaky), "db_conn_failed", "", "", "Could not connect"},
		{"db kind", &orm.DBError{Kind: orm.ErrSchema, Err: errors.New(leaky)}, "db_schema", "", "", "could not be completed"},
		{"backend missing", storage.BackendMissingError(8812), "storage_backend_missing", "", "", "install-questdb"},
		{"facts missing", errs.NewMsg(core.ErrFactsMissing, "%s", leaky), "facts_missing", "", "", "Stored data"},
		{"config file unreadable", errs.NewMsg(core.ErrIOReadFail, "Read /secret/path.yml fail"), "io_read_failed", "", "", "could not be read"},
		{"unclassified", errors.New(leaky), "query_failed", "", "", "could not be completed"},
		{"internal", errs.NewMsg(core.ErrRunTime, "%s", leaky), "query_failed", "", "", "could not be completed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := queryErrorOf(tc.err)
			if got.Code != tc.code || !strings.Contains(got.Message, tc.message) {
				t.Fatalf("got %+v", got)
			}
			details, _ := got.Details.(map[string]any)
			if details["reason"] != nilIfEmpty(tc.reason) || details["field"] != nilIfEmpty(tc.field) {
				t.Fatalf("details = %v", got.Details)
			}
			raw, _ := json.Marshal(got)
			for _, secret := range []string{"192.0.2.1", "secretpw", "user=u", "/secret/path", "8812"} {
				if strings.Contains(string(raw), secret) && !(secret == "8812" && tc.code == "storage_backend_missing") {
					t.Fatalf("%q leaks %s", raw, secret)
				}
			}
			fatal, _ := ClassifyError(tc.err)
			if tc.code != "query_failed" && fatal.Code != tc.code {
				t.Fatalf("the query code %s differs from the fatal code %s", tc.code, fatal.Code)
			}
		})
	}
}

func nilIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// A typed query error keeps its own code, and the exit status of every failed JSON query stays 2 whatever the class.
func TestQueryErrorExitStatusStaysTwo(t *testing.T) {
	for _, err := range []error{
		errs.NewMsg(core.ErrDbConnFail, "down"),
		storage.BackendMissingError(8812),
		Fail("invalid_artifact", "bad"),
		fmt.Errorf("plain"),
	} {
		cmd := &cobra.Command{Use: "q"}
		var out bytes.Buffer
		cmd.SetOut(&out)
		cmd.SetErr(&bytes.Buffer{})
		got := writeJSONQuery(cmd, nil, err)
		var exit QueryExit
		if !errors.As(got, &exit) || exit.Code != 2 {
			t.Fatalf("%v: exit %v", err, got)
		}
		var env struct{ Error QueryError }
		if jsonErr := json.Unmarshal(out.Bytes(), &env); jsonErr != nil || env.Error.Code == "" {
			t.Fatalf("%s", out.String())
		}
	}
	custom := queryErrorOf(Fail("invalid_artifact", "bad"))
	if custom.Code != "invalid_artifact" {
		t.Fatalf("%+v", custom)
	}
}
