package op_test

import (
	"strings"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/web/op"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"github.com/banbox/banexg/errs"
	"github.com/gofiber/fiber/v2"
)

// errs.Error() appends the Go call stack; neither a REST error nor a stored task message may show it.
func TestPageMessagesCarryNoCallStack(t *testing.T) {
	cause := errs.NewMsg(core.ErrBadConfig, "strategy %q is not registered\nsecond line", "demo")
	if !strings.Contains(cause.Error(), "  at ") {
		t.Fatal("fixture has no stack: " + cause.Error())
	}
	_, failure := op.Failure(fiber.NewError(fiber.StatusBadRequest, cause.Error()))
	for name, got := range map[string]string{"rest": failure.Reason, "task": tasks.SafeText(cause.Error())} {
		if strings.Contains(got, "  at ") || !strings.Contains(got, `strategy "demo" is not registered`) || !strings.Contains(got, "second line") {
			t.Errorf("%s message = %q", name, got)
		}
	}
}
