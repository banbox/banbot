package orm

import "github.com/banbox/banbot/config"

// The process-default storage path (Setup, Conn and the option-less helpers) reads DefaultConfig. Tests drive it
// the way command-line tools do: one installed configuration, whose fields a test sets and restores.
func init() {
	SetDefaultConfig(&config.Config{})
}
