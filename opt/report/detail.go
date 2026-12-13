package report

import (
	"os"

	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
)

// WriteDetail marshals v and writes it to path whole or not at all (temp file + rename). The error is typed:
// CodeMarshalFail or CodeIOWriteFail.
func WriteDetail(path string, v any) *errs.Error {
	data, err := utils2.Marshal(v)
	if err != nil {
		return errs.New(errs.CodeMarshalFail, err)
	}
	tmp := path + ".tmp"
	err = os.WriteFile(tmp, data, 0644)
	if err == nil {
		err = os.Rename(tmp, path)
	}
	if err != nil {
		_ = os.Remove(tmp)
		return errs.New(errs.CodeIOWriteFail, err)
	}
	return nil
}
