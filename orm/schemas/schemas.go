// Package schemas lists the reference-table schema steps of the orm packages. It sits above all of them, so a
// composition root (entry, tests that open a real database) can pass the complete list to Storage.EnsureSchema
// without storage knowing the owners of those tables.
package schemas

import (
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/fin"
	"github.com/banbox/banbot/orm/refdata"
	"github.com/banbox/banbot/orm/storage"
)

// RefSteps returns the schema steps of every reference table group: fundamentals (orm/fin), membership
// (orm/refdata) and instrument display names (orm/catalog).
func RefSteps() []storage.RefSchemaStep {
	return []storage.RefSchemaStep{fin.SchemaStep(), refdata.SchemaStep(), catalog.NameSchemaStep()}
}
