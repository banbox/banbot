package storagetest

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/storage"
)

func FinBenchStorage(b *testing.B, env, dbType string) *storage.Storage {
	b.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	dir := os.TempDir() + "/banbot-realdb"
	_ = os.MkdirAll(dir, 0o755)
	if resolved, err := filepath.EvalSymlinks(dir); err == nil {
		dir = resolved
	}
	cfg := &config.DatabaseConfig{Url: os.Getenv(env), DbType: dbType, AutoCreate: true, Migrate: true, MaxPoolSize: 30}
	storage, err := storage.OpenStorage(ctx, cfg, dir)
	if err != nil {
		b.Fatalf("open %s: %v", dbType, err)
	}
	b.Cleanup(storage.Close)
	if err := storage.EnsureSchema(ctx, cfg, KitRefSteps); err != nil {
		b.Fatal(err)
	}
	return storage
}
