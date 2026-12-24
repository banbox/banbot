package entry

import (
	"errors"
	"strings"
	"testing"
)

func TestSetupReason(t *testing.T) {
	connect := "failed to connect to `user=ux database=ux`:\n\t127.0.0.1:5432 (127.0.0.1): "
	for name, tc := range map[string]struct{ err, want string }{
		"missing database": {connect + `server error: FATAL: database "ux" does not exist (SQLSTATE 3D000)`, "database ux does not exist: create it with `createdb ux`"},
		"refused":          {connect + "dial error: dial tcp 127.0.0.1:5999: connect: connection refused", "connection refused at 127.0.0.1:5999"},
		"bad password":     {connect + `server error: FATAL: password authentication failed for user "ux" (SQLSTATE 28P01)`, "password authentication failed for database user ux"},
		"unknown host":     {connect + "hostname resolving error: lookup db.invalid: no such host", "database host db.invalid cannot be resolved"},
		"other":            {"open /Users/x/bandata/config.yml: dial postgres://u:hidden-pw@h/db failed\n  at /src/main.go:1 main.main", "open config.yml"},
	} {
		got := setupReason(errors.New(tc.err))
		if !strings.Contains(got, tc.want) || strings.Contains(got, "hidden-pw") || strings.Contains(got, "/Users/") || strings.Contains(got, "main.go") || len(got) > 300 {
			t.Errorf("%s: %q", name, got)
		}
	}
}
