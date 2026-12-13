package storage

import (
	"github.com/jackc/pgx/v5"
)

func QuoteIdent(name string) string {
	return pgx.Identifier{name}.Sanitize()
}
