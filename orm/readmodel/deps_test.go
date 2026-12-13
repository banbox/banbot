package readmodel_test

import (
	"os/exec"
	"strings"
	"testing"
)

// TestReadModelHasNoRuntimeDependency keeps the package usable by a tool that only looks at a database: no
// transitive import of the runtime composition, the data layer, execution or the web server.
func TestReadModelHasNoRuntimeDependency(t *testing.T) {
	out, err := exec.Command("go", "list", "-deps", "github.com/banbox/banbot/orm/readmodel").Output()
	if err != nil {
		t.Fatalf("go list: %v", err)
	}
	forbidden := []string{"/data", "/runtime", "/rtenv", "/entry", "/biz", "/web", "/execution", "/strat", "/cli", "/factor", "/script", "/control"}
	for _, pkg := range strings.Fields(string(out)) {
		rest, ok := strings.CutPrefix(pkg, "github.com/banbox/banbot")
		if !ok {
			continue
		}
		for _, bad := range forbidden {
			if rest == bad || strings.HasPrefix(rest, bad+"/") {
				t.Errorf("orm/readmodel imports %s", pkg)
			}
		}
	}
}
