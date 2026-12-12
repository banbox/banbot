package orm

import (
	"context"
	"errors"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/qdbx"
	"github.com/banbox/banexg/errs"
)

// verifyQuestRewriteTableSnapshot waits until the rows of table selected by predicate reproduce expected.
func (q *Queries) verifyQuestRewriteTableSnapshot(ctx context.Context, table, sidColumn, predicate string, expected *qdbx.TableSnapshot) *errs.Error {
	if err := q.storage.visibility().VerifyTableSnapshot(ctx, q.db, table, sidColumn, predicate, expected); err != nil {
		return NewDbErr(core.ErrDbReadFail, err)
	}
	return nil
}

// replaceVerifiedQuestTable swaps the temporary rewrite table in for table after the source was verified against
// the snapshot the temporary table was built from. The swap only starts from a qdbx.VerifiedPlan.
func (q *Queries) replaceVerifiedQuestTable(ctx context.Context, table, tmpTable, backupTable, sidColumn, sourcePredicate string, expected *qdbx.TableSnapshot) *errs.Error {
	swapper := q.storage.swapper()
	verified, err := swapper.Verify(ctx, q.db, qdbx.Plan{
		Source: table, Temp: tmpTable, Backup: backupTable, Label: "rewritten table",
		Expect: qdbx.TableExpectation(sidColumn, sourcePredicate, expected),
	})
	if err != nil {
		return swapDbErr(err)
	}
	if err := swapper.Replace(ctx, q.db, verified); err != nil {
		return swapDbErr(err)
	}
	return nil
}

// swapDbErr maps a qdbx swap failure to the ORM error codes: a verification read that failed after a clean
// rollback is a read failure, everything else an execution failure.
func swapDbErr(err error) *errs.Error {
	var swapErr *qdbx.SwapError
	if errors.As(err, &swapErr) && swapErr.ReadFailure {
		return NewDbErr(core.ErrDbReadFail, err)
	}
	return NewDbErr(core.ErrDbExecFail, err)
}
