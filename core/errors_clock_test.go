package core

import (
	"strconv"
	"testing"

	"github.com/banbox/banexg/errs"
)

// The spelled-out code must be banexg's CodeClockSkew wherever banexg names it.
func TestExgCodeClockSkew(t *testing.T) {
	if name := errs.NewMsg(ExgCodeClockSkew, "x").CodeName(); name != "ClockSkew" && name != strconv.Itoa(ExgCodeClockSkew) {
		t.Fatalf("code %d is %q, not ClockSkew", ExgCodeClockSkew, name)
	}
}
