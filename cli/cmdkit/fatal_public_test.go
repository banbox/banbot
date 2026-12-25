package cmdkit

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/banbox/banbot/internal/startfail"
	"github.com/banbox/banexg/errs"
)

func TestFatalLineDropsStacksAndHostPaths(t *testing.T) {
	cause := errs.NewMsg(errs.CodeRunTime, "open /Users/someone/bot/execution.db: denied")
	for _, err := range []error{
		cause,
		errors.New("start: " + cause.Error()),
		startfail.Refuse(errors.New("refused: "+cause.Error()), "ledger_frozen", map[string]any{"ledger": "/Users/someone/bot/execution.db", "detail": cause.Error()}),
	} {
		fatal, _ := ClassifyError(err)
		raw, _ := json.Marshal(fatal)
		for _, bad := range []string{"/Users/", "\\n  at ", ".go:"} {
			if strings.Contains(string(raw), bad) {
				t.Errorf("fatal line keeps %q: %s", bad, raw)
			}
		}
	}
}
