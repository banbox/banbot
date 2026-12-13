package storagetest

import (
	"testing"

	"github.com/banbox/banbot/orm/storage"
)

// enrichRetryPage is the page size a gap retry of storage uses.
func EnrichRetryPage(t *testing.T, page int) int {
	t.Helper()
	return TestStorage(t, false, storage.WithStorageOptions(func(o *storage.StorageOptions) { o.BarEnrichRetryPage = page })).BarEnrichRetryPage()
}
