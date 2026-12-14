package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/internal/testenv"
	"github.com/banbox/banbot/internal/testutil"
	"github.com/jackc/pgx/v5"
	"github.com/spf13/cobra"
)

// jsonCommandPaths lists every command that takes `--json`.
func jsonCommandPaths() []string {
	var paths []string
	var walk func(c *cobra.Command)
	walk = func(c *cobra.Command) {
		if c.Flags().Lookup("json") != nil {
			paths = append(paths, strings.TrimPrefix(c.CommandPath(), "banbot "))
		}
		for _, sub := range c.Commands() {
			walk(sub)
		}
	}
	walk(NewRootCommand())
	sort.Strings(paths)
	return paths
}

// oneJSONDocument fails unless stdout is exactly one JSON value (log lines or stray prints would break it).
func oneJSONDocument(t *testing.T, stdout []byte) {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader(stdout))
	var doc json.RawMessage
	if err := dec.Decode(&doc); err != nil {
		t.Fatalf("stdout is not a JSON document: %v\n%s", err, stdout)
	}
	if _, err := dec.Token(); err != io.EOF {
		t.Fatalf("stdout holds more than one JSON document (log lines?):\n%s", stdout)
	}
}

// Every `--json` command writes one JSON document and nothing else to stdout, whatever its outcome (success, an
// error envelope, bad arguments): log lines go to stderr. The loop covers the whole command tree, so a new
// `--json` command is checked without being listed here.
func TestJSONCommandsKeepStdoutForTheDocument(t *testing.T) {
	paths := jsonCommandPaths()
	if len(paths) < 15 {
		t.Fatalf("only %d --json commands found: %v", len(paths), paths)
	}
	missingDB := filepath.Join(t.TempDir(), "config.yml")
	if err := os.WriteFile(missingDB, []byte("database: {url: 'postgresql://user:pw@127.0.0.1:1/test', db_type: postgres}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, path := range paths {
		t.Run(path, func(t *testing.T) {
			args := append(strings.Fields(path), "--json", "--no-default", "--config", missingDB)
			stdout, _, _ := runJSONQueryProcess(t, args)
			if len(stdout) == 0 {
				// a command without the shared source flags answers the unknown-flag error as an envelope
				stdout, _, _ = runJSONQueryProcess(t, append(strings.Fields(path), "--json"))
			}
			oneJSONDocument(t, stdout)
		})
	}
}

// `tool db-migrate --apply --json` on a real database logs a lot of progress (migration steps, compression
// settings); stdout still carries the one result document and the log goes to stderr.
func TestDBMigrateApplyJSONStdoutIsOneDocument(t *testing.T) {
	testutil.RequireIntegration(t)
	for _, b := range []struct{ name, env, dbType string }{
		{"timescale", "BANBOT_TEST_PG_URL", "timescale"},
		{"questdb", "BANBOT_TEST_QDB_URL", "questdb"},
	} {
		t.Run(b.name, func(t *testing.T) {
			dsn := os.Getenv(b.env)
			if dsn == "" {
				t.Skipf("set %s", b.env)
			}
			dir := t.TempDir()
			if b.dbType == "timescale" {
				ctx := t.Context()
				admin, err := pgx.Connect(ctx, dsn)
				if err != nil {
					t.Fatal(err)
				}
				name := "banbot_jsonout_" + strconv.FormatInt(time.Now().UnixNano(), 36)
				t.Cleanup(func() {
					_, _ = admin.Exec(context.Background(), "DROP DATABASE IF EXISTS "+pgx.Identifier{name}.Sanitize()+" WITH (FORCE)")
					_ = admin.Close(context.Background())
				})
				if _, err := admin.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize()); err != nil {
					t.Fatal(err)
				}
				u, err := url.Parse(dsn)
				if err != nil {
					t.Fatal(err)
				}
				u.Path = "/" + name
				dsn = u.String()
			} else {
				defer testenv.LockRealDB()()
			}
			cfg := filepath.Join(dir, "config.yml")
			body := "env: test\ndatabase: {url: '" + dsn + "', db_type: " + b.dbType + ", auto_create: true, migrate: true}\n"
			if err := os.WriteFile(cfg, []byte(body), 0o600); err != nil {
				t.Fatal(err)
			}
			stdout, stderr, code := runJSONQueryProcess(t, []string{"tool", "db-migrate", "--apply", "--json", "--no-default", "--datadir", dir, "--config", cfg})
			if code != 0 {
				t.Fatalf("exit %d\nstdout=%s\nstderr=%s", code, stdout, stderr)
			}
			oneJSONDocument(t, stdout)
			if !bytes.Contains(stderr, []byte("migrat")) {
				t.Fatalf("the migration log must go to stderr:\n%s", stderr)
			}
		})
	}
}
