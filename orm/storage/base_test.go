package storage

import (
	"context"
	"testing"

	"github.com/banbox/banbot/orm/ormtest"
)

func TestSubQueriesBeginDelegatesToPoolConnection(t *testing.T) {
	_, err := (&SubQueries{Db: ormtest.BeginDelegatingDB{}}).Begin(context.Background())
	if err != context.Canceled {
		t.Fatalf("Begin error = %v, want delegated error %v", err, context.Canceled)
	}
}

func TestNormalizeDatabaseURLLegacyBracketedIPv4(t *testing.T) {
	got := NormalizeDatabaseURL("postgresql://user:pass@[127.0.0.1]:5432/ban")
	if got != "postgresql://user:pass@127.0.0.1:5432/ban" {
		t.Fatalf("normalized URL = %q", got)
	}
}
