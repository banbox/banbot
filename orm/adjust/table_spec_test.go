package adjust

import (
	"testing"

	"github.com/banbox/banbot/orm/calendarstore"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage"
)

// The generated DDL of the metadata tables equals the statements of the migration scripts, which stay the
// source of truth for databases that were created before the specs existed.
func TestTableSpecDDLMatchesTheMigrationScripts(t *testing.T) {
	quest, pg := &storage.QuestBackend{}, &storage.PgBackend{}
	for _, spec := range []*storage.TableSpec{CorpActionTable.Spec(), calendarstore.CalendarDaySpec, calendarstore.CalendarCovSpec, catalog.AliasSpec} {
		want := ormtest.NormalizeDDL(ormtest.MigrationStatement(t, storage.DdlQdbMigrations, spec.Quest))
		if got := ormtest.NormalizeDDL(quest.DDL(spec)[0]); got != want {
			t.Errorf("%s quest DDL\n got %s\nwant %s", spec.Quest, got, want)
		}
		want = ormtest.NormalizeDDL(ormtest.MigrationStatement(t, storage.DdlPgMigrations, spec.Pg))
		if got := ormtest.NormalizeDDL(pg.DDL(spec)[0]); got != want {
			t.Errorf("%s pg DDL\n got %s\nwant %s", spec.Pg, got, want)
		}
	}
}
