package series

import (
	"context"
	"testing"

	"github.com/banbox/banbot/orm/storage/storagetest"
)

func TestEnsureTimescaleCompressionSkipsQuestDB(t *testing.T) {
	storage := storagetest.TestStorage(t, true)
	if err := EnsureTimescaleCompressionWithStorage(context.Background(), storage); err != nil {
		t.Fatalf("expected QuestDB compression check to be skipped: %v", err)
	}
}
