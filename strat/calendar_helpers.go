package strat

// MinutesSinceOpen returns the wall-clock minutes from the open of the current trading day to the end of the
// current bar, e.g. `if m, ok := s.MinutesSinceOpen(); ok && m >= 30` runs from 30 minutes after the open. ok
// is false around the clock (no open) and when the bar end is outside a trading day.
func (s *StratJob) MinutesSinceOpen() (float64, bool) {
	if s == nil || s.Env == nil {
		return 0, false
	}
	ms, ok := s.Cal().SinceOpen(s.Env.TimeStop)
	return float64(ms) / 60000, ok
}

// MinutesToClose returns the wall-clock minutes from the end of the current bar to the last close of the
// current trading day (the early close on a half day), e.g. `if m, ok := s.MinutesToClose(); ok && m <= 5`
// acts in the last five minutes; 0 on the closing bar. ok is false around the clock and outside trading days.
func (s *StratJob) MinutesToClose() (float64, bool) {
	if s == nil || s.Env == nil {
		return 0, false
	}
	ms, ok := s.Cal().ToClose(s.Env.TimeStop)
	return float64(ms) / 60000, ok
}
