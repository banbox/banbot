package engine

// TakeRollEntries moves the held roll entries into the job's entry requests and reports whether there were any;
// the order manager then places them with ProcessOrders.
func (e Job) TakeRollEntries() bool {
	s := e.StratJob
	if s == nil {
		return false
	}
	state := Of(s).Eng().Exec()
	state.Mu.Lock()
	defer state.Mu.Unlock()
	if len(state.RollHeld) == 0 {
		return false
	}
	for _, req := range state.RollHeld {
		s.Entrys = append(s.Entrys, req)
		s.OrderNum++
	}
	state.RollHeld = nil
	return true
}
