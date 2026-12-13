package storage

import (
	"regexp"
	"strings"

	"github.com/banbox/banbot/orm"
	"github.com/jackc/pgx/v5"
)

// ReadOnly opens a Storage that never writes: EnsureSchema, the migrations, bulk inserts, the compact worker
// and every statement that is not a read are refused with orm.ErrReadOnly. TimescaleDB connections also start
// with default_transaction_read_only=on, so the server rejects a write that slips through; QuestDB has no such
// switch, so its guard is the statement check of SubQueries and the refusal of the ILP and DDL entry points.
func ReadOnly() StorageOption {
	return func(o *StorageOptions) { o.ReadOnly = true }
}

// ReadOnly reports whether the Storage refuses every write.
func (s *Storage) ReadOnly() bool { return s != nil && s.Opts.ReadOnly }

// errIfReadOnly is the refusal of operation op on a read-only Storage (nil otherwise).
func (s *Storage) errIfReadOnly(op string) error {
	if s.ReadOnly() {
		return orm.ReadOnlyError(op)
	}
	return nil
}

var (
	readOnlyLeadRe  = regexp.MustCompile(`(?i)^(select|show|explain|values|table|begin|start|commit|end|rollback|savepoint|release|set|reset|discard|listen|unlisten|deallocate|declare|fetch|close|with)\b`)
	readOnlyWriteRe = regexp.MustCompile(`(?i)\b(insert|update|delete|merge|truncate|drop|alter|create|rename|copy|vacuum|grant|revoke)\b`)
	readOnlyIntoRe  = regexp.MustCompile(`(?is)^select\b.*\binto\b`)
)

// stripSQLNoise removes leading whitespace, parentheses and comments.
func stripSQLNoise(sql string) string {
	for {
		sql = strings.TrimLeft(sql, " \t\r\n(;")
		switch {
		case strings.HasPrefix(sql, "--"):
			i := strings.IndexByte(sql, '\n')
			if i < 0 {
				return ""
			}
			sql = sql[i+1:]
		case strings.HasPrefix(sql, "/*"):
			i := strings.Index(sql, "*/")
			if i < 0 {
				return ""
			}
			sql = sql[i+2:]
		default:
			return sql
		}
	}
}

// IsReadOnlySQL reports whether sql only reads: a SELECT/SHOW/EXPLAIN/VALUES query (a WITH query without a
// data-modifying statement) or a session/transaction control statement. It is the QuestDB write guard and a
// second line of defence on TimescaleDB, so it errs on the side of refusing.
func IsReadOnlySQL(sql string) bool {
	body := stripSQLNoise(sql)
	lead := readOnlyLeadRe.FindString(body)
	if lead == "" {
		return false
	}
	switch strings.ToLower(lead) {
	case "with", "explain":
		return !readOnlyWriteRe.MatchString(body)
	case "select":
		return !readOnlyIntoRe.MatchString(body)
	}
	return true
}

// checkRead refuses a statement that is not a read on a read-only Storage.
func (q *SubQueries) checkRead(op, sql string) error {
	if q.Storage.ReadOnly() && !IsReadOnlySQL(sql) {
		return orm.ReadOnlyError(op)
	}
	return nil
}

type rejectedRow struct{ err error }

func (r rejectedRow) Scan(...any) error { return r.err }

func (q *SubQueries) checkBatch(b *pgx.Batch) error {
	if !q.Storage.ReadOnly() {
		return nil
	}
	for _, item := range b.QueuedQueries {
		if !IsReadOnlySQL(item.SQL) {
			return orm.ReadOnlyError("batch")
		}
	}
	return nil
}

// guard wraps a handle of a read-only Storage in the statement guard; other storages keep the raw handle.
func (s *Storage) guard(db DBTX) DBTX {
	if !s.ReadOnly() {
		return db
	}
	if sub, ok := db.(*SubQueries); ok && sub.Storage == s {
		return db
	}
	return &SubQueries{Db: db, Storage: s}
}
