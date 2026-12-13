package series

import (
	"context"
	"testing"

	ormStorage "github.com/banbox/banbot/orm/storage"
)

func TestEnsureTimescaleCompressionSkipsQuestDB(t *testing.T) {
	storage := ormStorage.TestStorage(t, true)
	if err := EnsureTimescaleCompressionWithStorage(context.Background(), storage); err != nil {
		t.Fatalf("expected QuestDB compression check to be skipped: %v", err)
	}
}
