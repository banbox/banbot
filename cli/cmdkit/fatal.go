package cmdkit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/banbox/banbot/internal/publictext"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/internal/botlease"
	"github.com/banbox/banbot/internal/fsroot"
	"github.com/banbox/banbot/internal/startfail"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/qdbx"
	"github.com/banbox/banbot/orm/readmodel"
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
	ExitDatabase = 4 // database failure (orm.DBError kinds, core.ErrDb*) or stored data a run needs is missing (facts_missing)
	ExitNetwork  = 5 // network or remote exchange failure
	ExitIO       = 6 // file system failure
	ExitCanceled = 7 // canceled or timed out
	ExitAuth     = 8 // credentials rejected
	ExitTrading  = 9 // trading or risk condition (liquidation, insufficient funds)
	// ExitStorageMissing: the local storage backend is not installed (storage_backend_missing): an operator action
	// (install it), unlike a database failure (ExitDatabase), which a retry may cure.
	ExitStorageMissing = 10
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
	// Reason names a start refusal (internal/startfail) and Params its fields; absent for other failures.
	Reason string         `json:"reason,omitempty"`
	Params map[string]any `json:"params,omitempty"`
}

// FatalCodes is the table of stable fatal error codes and their exit statuses (documented in the CLI reference).
var FatalCodes = map[string]int{
	"internal_error": ExitInternal, "command_failed": ExitInternal, "invalid_arguments": ExitUsage, "query_failed": ExitUsage,
	"bad_config": ExitConfig, "invalid_path": ExitConfig, "invalid_timeframe": ExitConfig, "invalid_symbol": ExitConfig,
	"invalid_bars": ExitConfig, "invalid_addr": ExitConfig, "invalid_cost": ExitConfig,
	"invalid_param": ExitConfig, "invalid_data": ExitConfig, "not_supported": ExitConfig, "data_not_found": ExitConfig,
	"facts_missing": ExitDatabase, "storage_backend_missing": ExitStorageMissing,
	"db_backend": ExitDatabase, "db_not_found": ExitDatabase, "db_conflict": ExitDatabase, "db_not_visible": ExitDatabase,
	"db_schema": ExitDatabase, "db_canceled": ExitCanceled, "db_read_only": ExitDatabase, "db_migration_required": ExitDatabase,
	"db_conn_failed": ExitDatabase, "db_read_failed": ExitDatabase, "db_exec_failed": ExitDatabase, "db_unique_violation": ExitDatabase,
	"net_error": ExitNetwork, "net_timeout": ExitNetwork, "remote_error": ExitNetwork, "rate_limited": ExitNetwork,
	"io_read_failed": ExitIO, "io_write_failed": ExitIO, "eof": ExitIO,
	"canceled": ExitCanceled, "timeout": ExitCanceled,
	"auth_failed": ExitAuth,
	"liquidation": ExitTrading, "low_funds": ExitTrading, "low_amount": ExitTrading, "exchange_not_ready": ExitTrading,
	"order_rejected": ExitTrading,
	// another process owns the bot now (internal/botlease): a restart would only find the same
	"lease_superseded": ExitConfig,
	// a declaration that differs from what the account is registered with and that the rules refuse (detail = the
	// rule code, field = the registration field of the first refused change)
	"registration_change_refused": ExitConfig,
	"out_of_resource":             ExitInternal, "cache_error": ExitInternal, "codec_error": ExitInternal,
}

// DetailPositionsUnmanaged is the detail of a fatal error that ended a run holding open positions.
const DetailPositionsUnmanaged = "positions_unmanaged"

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
	core.ErrInvalidCost: "invalid_cost", core.ErrFactsMissing: "facts_missing", core.ErrStorageBackendMissing: "storage_backend_missing",
	core.ErrDbConnFail: "db_conn_failed", core.ErrDbReadFail: "db_read_failed", core.ErrDbExecFail: "db_exec_failed",
	core.ErrDbUniqueViolation: "db_unique_violation",
	core.ErrLiquidation:       "liquidation", core.ErrLowFunds: "low_funds", core.ErrLowSrcAmount: "low_amount",
	core.ErrExgNotInit:   "exchange_not_ready",
	core.ErrNetWriteFail: "net_error", core.ErrNetReadFail: "net_error", core.ErrNetUnknown: "net_error",
	core.ErrNetTimeout: "net_timeout", core.ErrNetTemporary: "net_error", core.ErrNetConnect: "net_error",
	core.ErrIOReadFail: "io_read_failed", core.ErrIOWriteFail: "io_write_failed", core.ErrEOF: "eof",
	core.ErrAuthFail: "auth_failed", core.ErrRemoteError: "remote_error", core.ErrOutOfResource: "out_of_resource",
}

// exgCodes are the codes of banexg errors (errs.Code*): an exchange adapter failure, and every banbot error built
// with one of them.
var exgCodes = map[int]string{
	errs.CodeRunTime: "internal_error",
	errs.CodeNetFail: "net_error", errs.CodeConnectFail: "net_error", errs.CodeWsReadFail: "net_error", errs.CodeNetDisable: "net_error",
	errs.CodeRateLimit: "rate_limited", errs.CodeTemporarilyBanned: "rate_limited",
	errs.CodeInvalidResponse: "remote_error", errs.CodeWsInvalidMsg: "remote_error", errs.CodeExpired: "remote_error",
	errs.CodeSystemBusy: "remote_error", errs.CodeServerError: "remote_error", errs.CodeExecutionUnknown: "remote_error",
	errs.CodeExchangeError: "remote_error", errs.CodeStreamExpired: "remote_error", errs.CodeMarketUnavailable: "remote_error",
	errs.CodeNotSupport: "not_supported", errs.CodeUnsupportMarket: "not_supported", errs.CodeSandboxNotSupport: "not_supported",
	errs.CodeInvalidRequest: "invalid_param", errs.CodeParamRequired: "invalid_param", errs.CodeParamInvalid: "invalid_param",
	errs.CodePrecDecFail: "invalid_param", errs.CodeInvalidData: "invalid_data", errs.CodeDataNotFound: "data_not_found",
	errs.CodeInvalidTimeFrame: "invalid_timeframe", errs.CodeSymbolInvalid: "invalid_symbol", errs.CodeNoTrade: "invalid_symbol",
	errs.CodeBadExgName:  "bad_config",
	errs.CodeAccKeyError: "auth_failed", errs.CodeCredsRequired: "auth_failed", errs.CodeSignFail: "auth_failed",
	errs.CodeUnauthorized: "auth_failed", errs.CodeForbidden: "auth_failed", errs.CodeAccountRestricted: "auth_failed",
	errs.CodeMarketNotLoad: "exchange_not_ready",
	errs.CodeMarshalFail:   "codec_error", errs.CodeUnmarshalFail: "codec_error",
	errs.CodeIOWriteFail: "io_write_failed", errs.CodeIOReadFail: "io_read_failed",
	errs.CodeCancel: "canceled", errs.CodeShutdown: "canceled", errs.CodeTimeout: "timeout", errs.CodeOOM: "out_of_resource",
	errs.CodeInsufficientFunds: "low_funds", errs.CodeInsufficientMargin: "low_funds",
	errs.CodeOrderNotFound: "order_rejected", errs.CodeOrderRejected: "order_rejected", errs.CodeRiskLimit: "order_rejected",
	errs.CodePositionModeConflict: "order_rejected", errs.CodeReduceOnlyRejected: "order_rejected",
	errs.CodeDuplicateRequest: "order_rejected", errs.CodeNoChange: "order_rejected", errs.CodeOrderWouldTrigger: "order_rejected",
	errs.CodeOrderNotCancelable: "order_rejected", errs.CodeLeverageInvalid: "order_rejected",
	errs.CodePrecisionViolation: "order_rejected",
	errs.CodeClockSkew:          "remote_error", // the local clock differs from the venue's
}

// CodeOf is the stable fatal code of a banexg / core error code, "" for a code outside both tables.
func CodeOf(code int) string {
	if name, ok := coreCodes[code]; ok {
		return name
	}
	return exgCodes[code]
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

// typedCode is the code of the typed errors that carry no banexg / core code of their own. ErrorClasses lists
// every error type of the module with its class; the ones absent here are internal_error.
func typedCode(err error) (code, detail string) {
	var (
		plan       *config.RunPlanError
		notVisible *qdbx.TimeoutError
		swap       *qdbx.SwapError
		byteLimit  *orm.SeriesByteLimitError
		connect    *readmodel.ConnectError
	)
	switch {
	case errors.As(err, &plan):
		return "bad_config", string(plan.Rule)
	case errors.As(err, &notVisible):
		return "db_not_visible", ""
	case errors.As(err, &swap):
		return "db_backend", ""
	case errors.As(err, &byteLimit):
		return "out_of_resource", ""
	case errors.As(err, &connect):
		if connect.Code == "invalid_config" {
			return "bad_config", ""
		}
		return "db_conn_failed", ""
	case errors.Is(err, account.ErrCapitalExceedsBalance):
		return "low_funds", "capital_exceeds_balance"
	case errors.Is(err, ledger.ErrUnsupported): // also *ledger.UnsupportedError
		return "not_supported", ""
	case errors.Is(err, fsroot.ErrEscape):
		return "invalid_path", ""
	case errors.Is(err, readmodel.ErrArgument):
		return "invalid_param", ""
	}
	return "", ""
}

// ClassifyError maps a command failure onto a FatalError and its exit status, in the precedence: JSON query error,
// usage error, database kind, typed config issue, banexg/core error code, typed error without a code,
// cancellation, otherwise internal. A run-plan refusal (config.RunPlanError) carries its rule in Detail.
func ClassifyError(err error) (FatalError, int) {
	res, status := classifyError(err)
	res.Reason, res.Params = startfail.Of(err)
	// a host shows the line to its users: no stack or host path in it
	res.Message, res.Params = publictext.Text(res.Message), publictext.Map(res.Params)
	if res.Reason == "" && res.Detail == config.CodeVenueNoTestnet {
		res.Reason, res.Params = config.CodeVenueNoTestnet, map[string]any{"field": res.Field}
	}
	return res, status
}

func classifyError(err error) (FatalError, int) {
	if errors.Is(err, botlease.ErrSuperseded) {
		return FatalError{SchemaVersion: FatalSchemaVersion, Code: "lease_superseded", Message: botlease.ErrSuperseded.Error()}, ExitConfig
	}
	var unmanaged *account.UnmanagedPositionsError
	if errors.As(err, &unmanaged) {
		// the cause keeps its own class; the report says that positions are left unwatched
		res, status := classifyError(unmanaged.Err)
		res.Message = fmt.Sprintf("%d open position(s) are UNMANAGED, their software stops are not watched: %s", unmanaged.Positions, res.Message)
		res.Detail = DetailPositionsUnmanaged
		return res, status
	}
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
		if code := CodeOf(be.Code); code != "" && code != "internal_error" {
			return set(code)
		}
	}
	var refused *account.RegistrationRefusedError
	if errors.As(err, &refused) && len(refused.Changes) > 0 {
		res.Detail, res.Field = refused.Changes[0].Rule, refused.Changes[0].Field
		return set("registration_change_refused")
	}
	if code, detail := typedCode(err); code != "" {
		res.Detail = detail
		return set(code)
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
