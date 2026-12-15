package cmdkit

import "errors"

// queryFailedCode is the code of a query failure that has no class in the fatal-error table.
const queryFailedCode = "query_failed"

// classMessages are the fixed, safe messages of the classified failures of a JSON query command. The text of the
// underlying error is never shown: it can name hosts, users, databases or paths.
var classMessages = map[string]string{
	"bad_config":              "The configuration is invalid or incomplete.",
	"db_conn_failed":          "Could not connect to the configured database.",
	"storage_backend_missing": "The local storage backend (QuestDB) is not running and not installed. Install it with `bot tool install-questdb`, point database.url at a running server, or set database.db_type: timescale.",
	"facts_missing":           "Stored data the query needs is missing.",
	"io_read_failed":          "A configuration or data file could not be read.",
	"canceled":                "The query was canceled.",
	"timeout":                 "The query timed out.",
}

// databaseRequiredMessage is the message of bad_config with the reason database_required.
const databaseRequiredMessage = "The configuration has no database section (database.url); this query reads stored data."

// queryErrorOf is the QueryError of a failure that carries none: the class the fatal-error table gives it (the
// code the same failure has under `--error-format json`), a fixed safe message and, when the class names one, its
// stable reason (details.reason) and the configuration field. A failure without a class stays `query_failed`.
func queryErrorOf(err error) *QueryError {
	var query *QueryError
	if errors.As(err, &query) {
		return query
	}
	fatal, _ := ClassifyError(err)
	if fatal.Code == "internal_error" || fatal.Code == "command_failed" {
		return &QueryError{Code: queryFailedCode, Message: "The query could not be completed."}
	}
	out := &QueryError{Code: fatal.Code, Message: "The query could not be completed."}
	if msg, ok := classMessages[fatal.Code]; ok {
		out.Message = msg
	}
	if fatal.Detail == "database_required" {
		out.Message = databaseRequiredMessage
	}
	if fatal.Detail != "" || fatal.Field != "" {
		details := map[string]any{}
		if fatal.Detail != "" {
			details["reason"] = fatal.Detail
		}
		if fatal.Field != "" {
			details["field"] = fatal.Field
		}
		out.Details = details
	}
	return out
}
