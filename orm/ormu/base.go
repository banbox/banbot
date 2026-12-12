package ormu

import (
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/errs"
)

// ConnAt opens the banpub SQLite file at path.
func ConnAt(path string) (*Queries, *orm.TrackedDB, *errs.Error) {
	db, err := orm.DbLite(orm.DbPub, path, true, 10000)
	if err != nil {
		return nil, nil, err
	}
	return New(db), db, nil
}

const (
	BtStatusInit = iota + 1
	BtStatusRunning
	BtStatusDone
	BtStatusFail
)
