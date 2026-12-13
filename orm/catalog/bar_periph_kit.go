package catalog

import (
	"testing"

	"github.com/banbox/banbot/orm"
)

func BarPeriphCatalog(t *testing.T) *Catalog {
	t.Helper()
	items := make([]*orm.Instrument, 0, 4)
	for _, fam := range orm.BarFamilies() {
		items = append(items, orm.BarPeriphInstruments()[fam.Name])
	}
	c := NewCatalog()
	if err := c.SetInstruments(items); err != nil {
		t.Fatal(err)
	}
	return c
}
