package catalogtest

import (
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormtest"
)

func BarPeriphCatalog(t *testing.T) *catalog.Catalog {
	t.Helper()
	items := make([]*orm.Instrument, 0, 4)
	for _, fam := range orm.BarFamilies() {
		items = append(items, ormtest.BarPeriphInstruments()[fam.Name])
	}
	c := catalog.NewCatalog()
	if err := c.SetInstruments(items); err != nil {
		t.Fatal(err)
	}
	return c
}
