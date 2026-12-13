package engine

import "github.com/banbox/banbot/strat"

type bridgeBox struct{ b strat.AccountBridge }

// BindAccountBridge installs the account view jobs use for pre-checks and Exposure.
func (s *State) BindAccountBridge(b strat.AccountBridge) {
	if s != nil {
		s.bridge.Store(&bridgeBox{b: b})
	}
}

func (s *State) accountBridge() strat.AccountBridge {
	if s == nil {
		return nil
	}
	if box := s.bridge.Load(); box != nil {
		return box.b
	}
	return nil
}
