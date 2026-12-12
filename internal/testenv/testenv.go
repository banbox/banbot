// Package testenv is the process setup shared by test binaries: the explicit counterpart of the init side effects
// the foundation packages used to have. It is imported by tests only (layer 8).
package testenv

import (
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/rule"
)

// Setup applies the process setup of the entry point (UTC local zone, banbot timeframes, rule catalog).
func Setup() {
	btime.Setup()
	calendar.RegisterTimeframes()
	config.RegisterRuleCatalog(rule.NewCatalog())
}
