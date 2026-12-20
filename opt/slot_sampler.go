package opt

// slotSampler holds the equity sample of the bar time being processed. The engine feeds the bars of one bar time one
// after the other (one per symbol); the equity of that bar time is complete only after the last of them. arm is called
// after the first bar of a bar time was fed, due says that a bar of a later bar time is about to be fed (the sample
// is complete and must be taken before that bar changes any mark), take hands the sample out. The end of the run
// takes the last one before the positions are closed.
type slotSampler struct {
	pending          bool
	startMS, stampMS int64 // open time of the first bar; the bar time (end of its bars) the sample belongs to
}

func (s *slotSampler) arm(startMS, stampMS int64) {
	*s = slotSampler{pending: true, startMS: startMS, stampMS: stampMS}
}

// due reports whether a bar ending at endMS belongs to a later bar time than the pending sample.
func (s *slotSampler) due(endMS int64) bool { return s.pending && endMS > s.stampMS }

func (s *slotSampler) take() (startMS, stampMS int64, ok bool) {
	if !s.pending {
		return 0, 0, false
	}
	startMS, stampMS = s.startMS, s.stampMS
	*s = slotSampler{}
	return startMS, stampMS, true
}
