package readmodel

import "github.com/banbox/banbot/orm/storage"

// Backend names the backend of the database: "questdb" or "timescale".
func (r *Reader) Backend() string {
	if r.q != nil && r.q.Store != nil && r.q.Store.Kind() == storage.BackendQuest {
		return BackendQuestDB
	}
	return BackendTimescale
}

// Backend names.
const (
	BackendQuestDB   = "questdb"
	BackendTimescale = "timescale"
)
