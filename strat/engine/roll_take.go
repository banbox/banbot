package engine

// TakeRollEntries moves the held roll entries into the job's entry requests and reports whether there were any;
// the order manager then places them with ProcessOrders.
func (e Job) TakeRollEntries() bool { return e.Eng().TakeRollEntries() }
