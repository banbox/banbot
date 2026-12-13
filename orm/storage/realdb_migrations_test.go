package storage

import (
	"strconv"
	"strings"
	"testing"
)

// Both migration runners split their file on the words "-- version". A comment line that happens to start
// with them cuts the migration above it in two: the first half is recorded as applied and the second half,
// headed by text instead of a number, never runs. That shipped the instrument master without its tables on a
// real PostgreSQL once; every marker must therefore be a number, in increasing order.
func TestMigrationVersionMarkersAreNumeric(t *testing.T) {
	for name, ddl := range map[string]string{"pg_migrations.sql": DdlPgMigrations, "qdb_migrations.sql": DdlQdbMigrations} {
		sections := strings.Split(ddl, "-- version")
		var previous int64
		for _, section := range sections[1:] { // sections[0] is the file header
			head, _, _ := strings.Cut(section, "\n")
			if strings.Contains(head, "<") { // the header's description of the marker itself
				continue
			}
			version, err := strconv.ParseInt(strings.TrimSpace(head), 10, 64)
			if err != nil {
				t.Fatalf("%s: a line starts with the version marker but is not one: %q", name, "-- version"+head)
			}
			if version <= previous {
				t.Fatalf("%s: version %d follows %d", name, version, previous)
			}
			previous = version
		}
		if previous == 0 {
			t.Fatalf("%s has no version marker", name)
		}
	}
}
