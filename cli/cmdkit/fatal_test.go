package cmdkit

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/errs"
)

const fatalSecret = "SECRET_SENTINEL"

func TestFatalClassificationTable(t *testing.T) {
	issue := config.NewIssue(config.CodeVenueUnknown, "markets.crypto.venue", "markets.crypto.venue: unknown venue")
	for _, tc := range []struct {
		name   string
		err    error
		code   string
		exit   int
		field  string
		detail string
	}{
		{"usage", &UsageError{Err: errors.New("unknown flag: --x")}, "invalid_arguments", ExitUsage, "", ""},
		{"cobra text", errors.New("unknown command \"x\" for \"banbot\""), "invalid_arguments", ExitUsage, "", ""},
		{"query", Fail("invalid_artifact", "bad"), "invalid_artifact", 0, "", ""},
		{"config issue", errs.New(core.ErrBadConfig, issue), "bad_config", ExitConfig, "markets.crypto.venue", "venue_unknown"},
		{"config code", errs.NewMsg(core.ErrBadConfig, "x"), "bad_config", ExitConfig, "", ""},
		{"db not found", orm.DBErrorf(orm.ErrNotFound, core.ErrDbReadFail, "no row"), "db_not_found", ExitDatabase, "", ""},
		{"db conflict", orm.DBErrorf(orm.ErrConflict, core.ErrDbExecFail, "dup"), "db_conflict", ExitDatabase, "", ""},
		{"db not visible", orm.NotVisibleErr("late"), "db_not_visible", ExitDatabase, "", ""},
		{"db schema", orm.DBErrorf(orm.ErrSchema, core.ErrDbExecFail, "col"), "db_schema", ExitDatabase, "", ""},
		{"db canceled", orm.DBErrorf(orm.ErrCanceled, core.ErrDbReadFail, "ctx"), "db_canceled", ExitCanceled, "", ""},
		{"db read only", orm.ReadOnlyError("exec"), "db_read_only", ExitDatabase, "", ""},
		{"db migration required", orm.DBErrorf(orm.ErrMigrationRequired, core.ErrDbExecFail, "needs migrate"), "db_migration_required", ExitDatabase, "", ""},
		{"db backend", orm.DBErrorf(orm.ErrBackend, core.ErrDbConnFail, "down"), "db_backend", ExitDatabase, "", ""},
		{"db code only", errs.NewMsg(core.ErrDbConnFail, "down"), "db_conn_failed", ExitDatabase, "", ""},
		{"net", errs.NewMsg(core.ErrNetTimeout, "slow"), "net_timeout", ExitNetwork, "", ""},
		{"io", errs.NewMsg(core.ErrIOWriteFail, "disk"), "io_write_failed", ExitIO, "", ""},
		{"auth", errs.NewMsg(core.ErrAuthFail, "no"), "auth_failed", ExitAuth, "", ""},
		{"funds", errs.NewMsg(core.ErrLowFunds, "no"), "low_funds", ExitTrading, "", ""},
		{"canceled", fmt.Errorf("run: %w", context.Canceled), "canceled", ExitCanceled, "", ""},
		{"deadline", context.DeadlineExceeded, "timeout", ExitCanceled, "", ""},
		{"unknown", errors.New("boom"), "internal_error", ExitInternal, "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fatal, exit := ClassifyError(tc.err)
			if fatal.Code != tc.code || exit != tc.exit && tc.exit != 0 || fatal.Field != tc.field || fatal.Detail != tc.detail || fatal.SchemaVersion != 1 {
				t.Fatalf("got %+v exit %d", fatal, exit)
			}
			if want, ok := FatalCodes[fatal.Code]; ok && want != exit {
				t.Fatalf("the exit status %d of %q differs from the table (%d)", exit, fatal.Code, want)
			}
		})
	}
}

func TestEveryDocumentedCodeHasAnExitStatus(t *testing.T) {
	for _, code := range coreCodes {
		if _, ok := FatalCodes[code]; !ok {
			t.Fatalf("code %q is not in FatalCodes", code)
		}
	}
	for _, code := range dbKindCodes {
		if _, ok := FatalCodes[code]; !ok {
			t.Fatalf("code %q is not in FatalCodes", code)
		}
	}
}

func TestFatalLineGolden(t *testing.T) {
	var out bytes.Buffer
	exit := WriteFatalJSON(&out, errs.New(core.ErrBadConfig, config.NewIssue(config.CodeEnumInvalid, "env", "env must be one of prod, test, dry_run, got \"x\"")))
	cases := []string{out.String()}
	out.Reset()
	WriteFatalJSON(&out, orm.NotVisibleErr("rows not visible"))
	cases = append(cases, out.String())
	got := strings.Join(cases, "")
	const path = "testdata/fatal_json.golden"
	if os.Getenv("UPDATE_GOLDEN") == "1" {
		if err := os.WriteFile(path, []byte(got), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil || got != string(want) || exit != ExitConfig {
		t.Fatalf("fatal JSON changed (UPDATE_GOLDEN=1 regenerates): exit=%d err=%v\n got: %s\nwant: %s", exit, err, got, want)
	}
}

func TestFatalLineIsOneRedactedLine(t *testing.T) {
	var out bytes.Buffer
	err := errs.NewMsg(core.ErrDbConnFail, "dial postgresql://admin:%s@db:5432/x\nsecond line", fatalSecret)
	WriteFatalJSON(&out, err)
	line := out.String()
	if strings.Count(line, "\n") != 1 || strings.Contains(line, fatalSecret) || strings.Contains(line, "  at ") {
		t.Fatalf("fatal line = %q", line)
	}
	var decoded FatalError
	if json.Unmarshal([]byte(line), &decoded) != nil || decoded.Code != "db_conn_failed" {
		t.Fatalf("decoded = %+v", decoded)
	}
}

func TestErrorFormatJSONDetection(t *testing.T) {
	for args, want := range map[string]bool{
		"backtest --error-format json":    true,
		"backtest --error-format=json":    true,
		"backtest --progress-format=json": true,
		"backtest --progress-format text": false,
		"backtest --error-format text":    false,
		"backtest":                        false,
		"backtest -- --error-format=json": false,
	} {
		if got := ErrorFormatJSON(strings.Fields(args)); got != want {
			t.Fatalf("%q: got %v", args, got)
		}
	}
}
