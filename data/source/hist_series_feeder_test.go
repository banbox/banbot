package source

import (
	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
)

func testErr(msg string) *errs.Error {
	return errs.NewMsg(core.ErrDbReadFail, "%s", msg)
}
