package factor

const (
	opStaleFlag = "stale-flag"
	opFresh     = "fresh"
)

// Instruments of one universe may trade on different calendars. The decision grid follows one reference
// calendar; an as-of bar stream (AsOfField) gives every instrument its latest bar whose END is at or before
// the grid time, so a market that closes later the same day contributes its previous close and nothing of the
// current one. An instrument without a new bar since the previous grid carries its last value: that value is
// the latest information known at the grid and takes part in cross-sectional statistics, and it is flagged by
// StaleFlag so a factor can tell it apart or drop it with Fresh.

// StaleFlag is a boolean leaf over an as-of stream: 1 when the instrument's latest visible observation ended
// one decision interval or more before the grid time (no bar closed inside the current decision interval), 0
// when a bar closed inside it. maxAge is the stream's hard staleness cap: past it the snapshot barrier rejects
// the stream, as for AsOfField.
func StaleFlag(source, sourceTimeFrame, decisionTimeFrame string, maxAge int64) *Node {
	n := node(opStaleFlag, TS)
	n.Spec.TimeFrame = decisionTimeFrame
	n.Spec.Source = source
	n.Spec.SourceTimeFrame = sourceTimeFrame
	if sourceTimeFrame != decisionTimeFrame || maxAge != 0 {
		n.Spec.AvailabilityPolicy = "asof-latest"
		n.Spec.SamplingPolicy = "decision-grid"
		n.Spec.MaxAge = maxAge
	}
	return n
}

// Fresh passes value through while flag is 0 and yields Stale while it is set, which removes carried values
// from downstream cross-sectional statistics. An invalid flag propagates.
func Fresh(value, flag *Node) *Node { return node(opFresh, TS, value, flag) }

func staleFlagValue(spec NodeSpec, snapshot *Snapshot, sid int32) Numeric {
	row, ok := snapshot.rows[StreamKey{sid, spec.Source, spec.SourceTimeFrame}]
	if !ok {
		return Numeric{nan, Missing}
	}
	interval, parsed := ParseTimeFrameMS(spec.TimeFrame)
	if !parsed {
		interval = 1
	}
	if snapshot.spec.GridTime-row.EventTime >= interval {
		return Numeric{1, Valid}
	}
	return Numeric{0, Valid}
}

func freshValue(value, flag Numeric) Numeric {
	if flag.Validity != Valid {
		return Numeric{nan, flag.Validity}
	}
	if flag.Value > 0 {
		return Numeric{nan, Stale}
	}
	return normalized(value)
}
