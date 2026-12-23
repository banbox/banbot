package account

import "go.uber.org/zap"

// AlertKey marks a log entry that needs the operator: a live robot forwards it to its notification channels
// (the account layer logs on the process logger, which has no notification core of its own).
const AlertKey = "operator_alert"

func alertField() zap.Field { return zap.Bool(AlertKey, true) }
