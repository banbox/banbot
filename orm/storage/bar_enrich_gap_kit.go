package storage

import (
	"testing"
)

// enrichRetryPage is the page size a gap retry of storage uses.
func EnrichRetryPage(t *testing.T, page int) int {
	t.Helper()
	return TestStorage(t, false, WithStorageOptions(func(o *StorageOptions) { o.BarEnrichRetryPage = page })).BarEnrichRetryPage()
}
