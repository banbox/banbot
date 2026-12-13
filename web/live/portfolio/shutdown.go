package portfolio

import (
	"github.com/banbox/banbot/internal/lifecycle"
)

// shutdownProgress is the shutdown journal of the robot and of the execution owner behind it.
type ShutdownProgress struct {
	Robot lifecycle.Snapshot  `json:"robot"`
	Owner *lifecycle.Snapshot `json:"owner,omitempty"`
}
