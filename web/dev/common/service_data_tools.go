package common

import (
	"net/http"
)

func (s *Core) ClaimMaintenance() int {
	s.Tools.Mu.Lock()
	defer s.Tools.Mu.Unlock()
	if s.Stopped.Load() {
		return http.StatusServiceUnavailable
	}
	if s.Tools.Running {
		return http.StatusConflict
	}
	s.Tools.Running = true
	s.Wg.Add(1)
	return http.StatusOK
}
