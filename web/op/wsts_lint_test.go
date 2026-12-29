package op

import (
	"strings"
	"testing"
)

// The frame types use nothing the linter forbids, so a blanket disable is itself reported as unused.
func TestTopicTypesCarryNoUnusedLintDirective(t *testing.T) {
	if out := TypeScriptTopics(); strings.Contains(out, "eslint-disable") || !strings.HasPrefix(out, "// Code generated") {
		t.Fatalf("header:\n%s", out)
	}
}
