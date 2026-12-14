package config

import (
	"strings"
	"testing"
)

// database.retention was never read: an old template that still carries it loads, with a warning, and the key is
// not part of the schema any more.
func TestIgnoredDatabaseRetentionLoadsWithWarning(t *testing.T) {
	spec, err := LoadSpec(&LoadOptions{NoDefault: true, ConfigData: "time_start: '20240101'\ntime_end: '20240201'\ndatabase: {url: 'postgresql://u:p@127.0.0.1:5432/db', retention: all}\n"}, false)
	if err != nil {
		t.Fatal(err)
	}
	var warned bool
	for _, w := range spec.Warnings() {
		warned = warned || strings.Contains(w, "database.retention is ignored")
	}
	if !warned {
		t.Fatalf("no warning for the ignored key: %v", spec.Warnings())
	}
	if _, ok := LookupField("database.retention"); ok {
		t.Fatal("database.retention is still a declared key")
	}
}
