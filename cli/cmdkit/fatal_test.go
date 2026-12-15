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
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/internal/fsroot"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/qdbx"
	"github.com/banbox/banbot/orm/readmodel"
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
		{"query", Fail("invalid_artifact", "bad"), "invalid_artifact", ExitUsage, "", ""},
		{"query code in the table", Fail("db_not_found", "x"), "db_not_found", ExitDatabase, "", ""},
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
		{"capital over balance", fmt.Errorf("start: %w: declared 5, settled cash 3", account.ErrCapitalExceedsBalance), "low_funds", ExitTrading, "", "capital_exceeds_balance"},
		{"facts missing", errs.NewMsg(core.ErrFactsMissing, "stored instrument master of venue sse lacks facts"), "facts_missing", ExitDatabase, "", ""},
		{"storage backend missing", errs.NewMsg(core.ErrStorageBackendMissing, "QuestDB is not installed"), "storage_backend_missing", ExitStorageMissing, "", ""},
		{"exg param", errs.NewMsg(errs.CodeParamInvalid, "bad"), "invalid_param", ExitConfig, "", ""},
		{"exg not supported", errs.NewMsg(errs.CodeNotSupport, "no"), "not_supported", ExitConfig, "", ""},
		{"exg io", errs.NewMsg(errs.CodeIOReadFail, "no file"), "io_read_failed", ExitIO, "", ""},
		{"exg rate limit", errs.NewMsg(errs.CodeRateLimit, "slow down"), "rate_limited", ExitNetwork, "", ""},
		{"exg unauthorized", errs.NewMsg(errs.CodeUnauthorized, "key"), "auth_failed", ExitAuth, "", ""},
		{"exg order", errs.NewMsg(errs.CodeOrderRejected, "no"), "order_rejected", ExitTrading, "", ""},
		{"exg cancel", errs.NewMsg(errs.CodeCancel, "stop"), "canceled", ExitCanceled, "", ""},
		{"runtime code", errs.NewMsg(errs.CodeRunTime, "boom"), "internal_error", ExitInternal, "", ""},
		{"runtime code around a cancellation", errs.New(core.ErrRunTime, context.Canceled), "canceled", ExitCanceled, "", ""},
		{"bad param", config.NewBadParamError("ma", "length must be positive"), "bad_config", ExitConfig, "", ""},
		{"run plan rule", fmt.Errorf("plan: %w", config.ValidateLiveEnv("paper")), "bad_config", ExitConfig, "", "live_env"},
		{"qdb visibility timeout", &qdbx.TimeoutError{What: "rows", Waited: time.Second}, "db_not_visible", ExitDatabase, "", ""},
		{"qdb swap", &qdbx.SwapError{Err: errors.New("rename failed")}, "db_backend", ExitDatabase, "", ""},
		{"series byte limit", &orm.SeriesByteLimitError{Limit: 1, Observed: 2}, "out_of_resource", ExitInternal, "", ""},
		{"readmodel connect", &readmodel.ConnectError{Code: "database_unavailable", Message: "down"}, "db_conn_failed", ExitDatabase, "", ""},
		{"readmodel config", &readmodel.ConnectError{Code: "invalid_config", Message: "no url"}, "bad_config", ExitConfig, "", ""},
		{"readmodel argument", fmt.Errorf("%w: bad cursor", readmodel.ErrArgument), "invalid_param", ExitConfig, "", ""},
		{"ledger unsupported", &ledger.UnsupportedError{Feature: "options exercise"}, "not_supported", ExitConfig, "", ""},
		{"path escape", fmt.Errorf("fsroot: %w", fsroot.ErrEscape), "invalid_path", ExitConfig, "", ""},
		{"canceled", fmt.Errorf("run: %w", context.Canceled), "canceled", ExitCanceled, "", ""},
		{"deadline", context.DeadlineExceeded, "timeout", ExitCanceled, "", ""},
		{"unknown", errors.New("boom"), "internal_error", ExitInternal, "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fatal, exit := ClassifyError(tc.err)
			if fatal.Code != tc.code || exit != tc.exit || fatal.Field != tc.field || fatal.Detail != tc.detail || fatal.SchemaVersion != 1 {
				t.Fatalf("got %+v exit %d", fatal, exit)
			}
			if want, ok := FatalCodes[fatal.Code]; ok && want != exit {
				t.Fatalf("the exit status %d of %q differs from the table (%d)", exit, fatal.Code, want)
			}
		})
	}
}

func TestEveryDocumentedCodeHasAnExitStatus(t *testing.T) {
	for _, table := range []map[int]string{coreCodes, exgCodes} {
		for _, code := range table {
			if _, ok := FatalCodes[code]; !ok {
				t.Fatalf("code %q is not in FatalCodes", code)
			}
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

// TestEveryErrorCodeExitsNonZero walks every code of the table, and a code outside it (a query command's own
// code such as invalid_config), through ClassifyError: no error may exit 0, and the exit status matches the
// table in doc/project/08.
func TestEveryErrorCodeExitsNonZero(t *testing.T) {
	codes := map[string]bool{"invalid_config": true, "invalid_expression": true, "not_found": true, "": true}
	for code := range FatalCodes {
		codes[code] = true
	}
	for code := range codes {
		fatal, exit := ClassifyError(Fail(code, "boom"))
		if exit < ExitInternal || exit > ExitStorageMissing {
			t.Errorf("QueryError %q exits %d", code, exit)
		}
		if fatal.Code != code {
			t.Errorf("QueryError %q classified as %q", code, fatal.Code)
		}
		if want, ok := FatalCodes[code]; ok && exit != want {
			t.Errorf("QueryError %q exits %d, table says %d", code, exit, want)
		}
		var out bytes.Buffer
		if got := WriteFatalJSON(&out, Fail(code, "boom")); got != exit || got == 0 {
			t.Errorf("WriteFatalJSON(%q) = %d, classify says %d", code, got, exit)
		}
	}
	for code, status := range FatalCodes {
		if status < ExitInternal || status > ExitStorageMissing {
			t.Errorf("FatalCodes[%q] = %d", code, status)
		}
	}
}

// TestExitCodeTableMatchesDocs parses the exit-code table of doc/project/08 and compares it with FatalCodes.
func TestExitCodeTableMatchesDocs(t *testing.T) {
	raw, err := os.ReadFile("../../doc/project/08_entry_opt_web_rpc.md")
	if err != nil {
		t.Skipf("doc not available: %v", err)
	}
	doc := map[string]int{}
	inTable := false
	for _, line := range strings.Split(string(raw), "\n") {
		if strings.HasPrefix(line, "  | 退出码 | 含义 | 码 |") {
			inTable = true
			continue
		}
		if !inTable {
			continue
		}
		cells := strings.Split(strings.TrimSpace(line), "|")
		if len(cells) < 4 {
			break
		}
		status := 0
		if _, err := fmt.Sscanf(strings.TrimSpace(cells[1]), "%d", &status); err != nil {
			continue // the separator row
		}
		for _, part := range strings.Split(cells[3], "`") {
			if part = strings.TrimSpace(part); part != "" && part != "、" && !strings.ContainsAny(part, "、") {
				doc[part] = status
			}
		}
	}
	if len(doc) == 0 {
		t.Fatal("exit-code table not found in doc/project/08")
	}
	for code, status := range FatalCodes {
		if got, ok := doc[code]; !ok || got != status {
			t.Errorf("code %q: doc says %d (listed=%v), FatalCodes says %d", code, got, ok, status)
		}
	}
	for code := range doc {
		if _, ok := FatalCodes[code]; !ok {
			t.Errorf("doc lists %q, which is not in FatalCodes", code)
		}
	}
}

// A refused registration change is a configuration problem: the code, the rule and the first field are in the line.
func TestRegistrationRefusalIsClassified(t *testing.T) {
	err := fmt.Errorf("hub: %w", &account.RegistrationRefusedError{Changes: []account.RegistrationChange{{Field: "capital[s]", Rule: "registration_capital_lowered", Reason: "holds positions"}}})
	fatal, status := ClassifyError(err)
	if fatal.Code != "registration_change_refused" || fatal.Detail != "registration_capital_lowered" || fatal.Field != "capital[s]" || status != ExitConfig {
		t.Fatal(fatal, status)
	}
}
