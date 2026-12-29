package account

import (
	"github.com/banbox/banbot/execution/store"
	"go.uber.org/zap"
)

// AlertKey marks a log entry that needs the operator: a live robot forwards it to its notification channels
// (the account layer logs on the process logger, which has no notification core of its own).
const AlertKey = "operator_alert"

// ExitAlert is an exit order the venue cancelled or refused while the position stayed open.
type ExitAlert = store.ExitAlert

func alertField() zap.Field { return zap.Bool(AlertKey, true) }
