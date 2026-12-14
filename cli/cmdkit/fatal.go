package cmdkit

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/errs"
)

// FatalSchemaVersion is the schema_version of the fatal-error line `--error-format json` writes to stderr.
const FatalSchemaVersion = 1

// Process exit codes of a command that failed with `--error-format json` (or `--progress-format json`). Without
// JSON mode every failure still exits 1, except the JSON query commands, which keep their own status 2.
const (
	ExitInternal = 1 // unclassified failure, runtime failure, panic
	ExitUsage    = 2 // invalid command line, or a JSON query command that failed
	ExitConfig   = 3 // invalid configuration or input value
	ExitDatabase = 4 // database failure (orm.DBError kinds, core.ErrDb*)
	ExitNetwork  = 5 // network or remote exchange failure
	ExitIO       = 6 // file system failure
	ExitCanceled = 7 // canceled or timed out
	ExitAuth     = 8 // credentials rejected
	ExitTrading  = 9 // trading or risk condition (liquidation, insufficient funds)
)

// FatalError is the single JSON line written to stderr when a command fails in JSON error mode. Code is stable.
// Field and Detail are set when the failure is a configuration problem: the rule code and the field path of the
// first typed config.Issue.
type FatalError struct {
	SchemaVersion int    `json:"schema_version"`
	Code          string `json:"code"`
	Message       string `json:"message"`
	Detail        string `json:"detail,omitempty"`
	Field         string `json:"field,omitempty"`
}

// FatalCodes is the table of stable fatal error codes and their exit statuses (documented in the CLI reference).
var FatalCodes = map[string]int{
	"internal_error": ExitInternal, "command_failed": ExitInternal, "invalid_arguments": ExitUsage, "query_failed": ExitUsage,
	"bad_config": ExitConfig, "invalid_path": ExitConfig, "invalid_timeframe": ExitConfig, "invalid_symbol": ExitConfig,
	"invalid_bars": ExitConfig, "invalid_addr": ExitConfig, "invalid_cost": ExitConfig,
	"db_backend": ExitDatabase, "db_not_found": ExitDatabase, "db_conflict": ExitDatabase, "db_not_visible": ExitDatabase,
	"db_schema": ExitDatabase, "db_canceled": ExitCanceled, "db_read_only": ExitDatabase, "db_migration_required": ExitDatabase,
	"db_conn_failed": ExitDatabase, "db_read_failed": ExitDatabase, "db_exec_failed": ExitDatabase, "db_unique_violation": ExitDatabase,
	"net_error": ExitNetwork, "net_timeout": ExitNetwork, "remote_error": ExitNetwork,
	"io_read_failed": ExitIO, "io_write_failed": ExitIO, "eof": ExitIO,
	"canceled": ExitCanceled, "timeout": ExitCanceled,
	"auth_failed": ExitAuth,
	"liquidation": ExitTrading, "low_funds": ExitTrading, "low_amount": ExitTrading, "exchange_not_ready": ExitTrading,
	"out_of_resource": ExitInternal, "cache_error": ExitInternal, "codec_error": ExitInternal,
}

// ExitStatusOf is the process exit status of a fatal error code: the FatalCodes entry, or ExitUsage for a code
// outside the table. Only a QueryError carries such a code (the query commands own their error codes, such as
// invalid_artifact); a failed query exits 2, as it does under --json, so no error ever exits 0.
func ExitStatusOf(code string) int {
	if status, ok := FatalCodes[code]; ok && status != 0 {
		return status
	}
	return ExitUsage
}

var coreCodes = map[int]string{
	core.ErrRunTime: "internal_error", core.ErrTimeout: "timeout", core.ErrCacheErr: "cache_error",
	core.ErrMarshalFail: "codec_error", core.ErrCompressFail: "codec_error", core.ErrDeCompressFail: "codec_error",
	core.ErrDecryptFail: "codec_error", core.ErrEncryptFail: "codec_error",
	core.ErrBadConfig: "bad_config", core.ErrInvalidPath: "invalid_path", core.ErrInvalidTF: "invalid_timeframe",
	core.ErrInvalidSymbol: "invalid_symbol", core.ErrInvalidBars: "invalid_bars", core.ErrInvalidAddr: "invalid_addr",
	core.ErrInvalidCost: "invalid_cost",
	core.ErrDbConnFail:  "db_conn_failed", core.ErrDbReadFail: "db_read_failed", core.ErrDbExecFail: "db_exec_failed",
	core.ErrDbUniqueViolation: "db_unique_violation",
	core.ErrLiquidation:       "liquidation", core.ErrLowFunds: "low_funds", core.ErrLowSrcAmount: "low_amount",
	core.ErrExgNotInit:   "exchange_not_ready",
	core.ErrNetWriteFail: "net_error", core.ErrNetReadFail: "net_error", core.ErrNetUnknown: "net_error",
	core.ErrNetTimeout: "net_timeout", core.ErrNetTemporary: "net_error", core.ErrNetConnect: "net_error",
	core.ErrIOReadFail: "io_read_failed", core.ErrIOWriteFail: "io_write_failed", core.ErrEOF: "eof",
	core.ErrAuthFail: "auth_failed", core.ErrRemoteError: "remote_error", core.ErrOutOfResource: "out_of_resource",
}

var dbKindCodes = map[orm.ErrKind]string{
	orm.ErrBackend: "db_backend", orm.ErrNotFound: "db_not_found", orm.ErrConflict: "db_conflict",
	orm.ErrNotVisible: "db_not_visible", orm.ErrSchema: "db_schema", orm.ErrCanceled: "db_canceled",
	orm.ErrReadOnly: "db_read_only", orm.ErrMigrationRequired: "db_migration_required",
}

// UsageError marks a command-line mistake (unknown flag, bad argument); the root command wraps flag errors in it.
type UsageError struct{ Err error }

func (e *UsageError) Error() string { return e.Err.Error() }
func (e *UsageError) Unwrap() error { return e.Err }

var usagePrefixes = []string{"unknown command", "unknown flag", "unknown shorthand flag", "flag needs an argument",
	"invalid argument", "required flag", "accepts ", "requires at least", "requires at most", "if any flags in the group"}

// ClassifyError maps a command failure onto a FatalError and its exit status, in the precedence: JSON query error,
// usage error, database kind, typed config issue, banexg/core error code, cancellation, otherwise internal.
func ClassifyError(err error) (FatalError, int) {
	res := FatalError{SchemaVersion: FatalSchemaVersion, Message: oneLine(err)}
	set := func(code string) (FatalError, int) {
		res.Code = code
		return res, ExitStatusOf(code)
	}
	var query *QueryError
	if errors.As(err, &query) {
		res.Message = config.RedactText(query.Message)
		res.Code = query.Code
		return res, ExitStatusOf(query.Code)
	}
	var usage *UsageError
	if errors.As(err, &usage) {
		return set("invalid_arguments")
	}
	var db *orm.DBError
	if errors.As(err, &db) {
		if code, ok := dbKindCodes[db.Kind]; ok {
			return set(code)
		}
	}
	if issues := config.IssuesOf(err); len(issues) > 0 {
		res.Detail, res.Field = issues[0].Code, issues[0].Field
		res.Code = "bad_config"
		return res, ExitConfig
	}
	var be *errs.Error
	if errors.As(err, &be) {
		if code, ok := coreCodes[be.Code]; ok {
			return set(code)
		}
	}
	if errors.Is(err, context.Canceled) {
		return set("canceled")
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return set("timeout")
	}
	for _, prefix := range usagePrefixes {
		if strings.HasPrefix(err.Error(), prefix) {
			return set("invalid_arguments")
		}
	}
	return set("internal_error")
}

// oneLine is the message of err without call stacks, with connection-string credentials masked.
func oneLine(err error) string {
	var be *errs.Error
	msg := err.Error()
	if errors.As(err, &be) {
		msg = be.Message()
	}
	return config.RedactText(strings.TrimSpace(msg))
}

// WriteFatalJSON writes the fatal-error line of err to w and returns the exit status for it.
func WriteFatalJSON(w io.Writer, err error) int {
	fatal, code := ClassifyError(err)
	raw, encodeErr := json.Marshal(fatal)
	if encodeErr != nil {
		raw = []byte(`{"schema_version":1,"code":"internal_error","message":"The error could not be encoded."}`)
	}
	_, _ = w.Write(append(raw, '\n'))
	return code
}

// ErrorFormatJSON reports whether the command line asks for JSON failures: `--error-format json`, or
// `--progress-format json` (a machine consumer of the progress lines also wants machine errors). It scans the
// raw arguments because a failure can happen before flag parsing finishes.
func ErrorFormatJSON(args []string) bool {
	for i, arg := range args {
		if arg == "--" {
			break
		}
		name, value, hasValue := strings.Cut(arg, "=")
		if name != "--error-format" && name != "--progress-format" {
			continue
		}
		if !hasValue && i+1 < len(args) {
			value = args[i+1]
		}
		if value == "json" {
			return true
		}
	}
	return os.Getenv("BANBOT_ERROR_FORMAT") == "json"
}

// WriteFatalLine writes a fatal-error line with an explicit code (a failure the error model has no class for).
func WriteFatalLine(w io.Writer, code, message string) (int, error) {
	raw, err := json.Marshal(FatalError{SchemaVersion: FatalSchemaVersion, Code: code, Message: config.RedactText(message)})
	if err != nil {
		return 0, err
	}
	return w.Write(append(raw, '\n'))
}
