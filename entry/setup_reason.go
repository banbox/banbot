package entry

import (
	"fmt"
	"regexp"
	"strings"

	tasks "github.com/banbox/banbot/web/workspace/task"
)

var setupCauses = []struct {
	match *regexp.Regexp
	text  string // %[1]s is the captured name or address
}{
	{regexp.MustCompile(`database "([^"]+)" does not exist`), "database %[1]s does not exist: create it with `createdb %[1]s` (banbot creates tables, not databases)"},
	{regexp.MustCompile(`dial tcp ([^\s]+): connect: connection refused`), "connection refused at %[1]s: is the database running, and are the host and port of database.url right?"},
	{regexp.MustCompile(`password authentication failed for user "([^"]+)"`), "password authentication failed for database user %[1]s: check database.url"},
	{regexp.MustCompile(`lookup ([^\s:]+)[^\n]*: no such host`), "database host %[1]s cannot be resolved: check database.url"},
}

// setupReason says why the workbench started in setup-only mode, as a client may read it: a classified cause, else
// the first line of the error without stack, secrets or server directories.
func setupReason(err error) string {
	text := err.Error()
	for _, cause := range setupCauses {
		if found := cause.match.FindStringSubmatch(text); found != nil {
			return fmt.Sprintf(cause.text, strings.TrimSpace(found[1]))
		}
	}
	return tasks.PublicFailure(text)
}
