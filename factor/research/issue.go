package research

// Severities of an Issue.
const (
	IssueError   = "error"
	IssueWarning = "warning"
)

// Codes of an Issue. A code is stable; the message is for people.
const (
	// IssueGridMisaligned: at least GridMisalignErrorShare of the closed bars the plan reads carry an end that is not
	// on the decision grid of the run (error). IssueGridPartlyMisaligned: some, but fewer (warning).
	IssueGridMisaligned       = "factor_grid_misaligned"
	IssueGridPartlyMisaligned = "factor_grid_partly_misaligned"
)

// GridMisalignErrorShare is the share of required rows (over all decisions after the warm-up) that must be
// misaligned for the run to carry the error issue: half of the data cannot be read by the decision grid.
const GridMisalignErrorShare = 0.5

// Issue is one structured finding about a finished run, in the shape of the other diagnostics ({severity, code,
// path, message}). StrategyID names the strategy the finding belongs to; Path the configuration field that decides
// it ("run_timeframes": the decision timeframe, whose grid the data does not follow).
type Issue struct {
	Severity   string     `json:"severity"`
	Code       string     `json:"code"`
	Path       string     `json:"path"`
	StrategyID string     `json:"strategy_id,omitempty"`
	Message    string     `json:"message"`
	Grid       *GridIssue `json:"grid,omitempty"`
}

// GridIssue is the evidence of a grid misalignment: the counts, the grid the run decided on and the phase of the
// bars it found instead.
type GridIssue struct {
	Timeframe string `json:"timeframe"`
	// Calendar is the id of the reference calendar of the decision grid, "24x7" for the UTC epoch grid.
	Calendar string `json:"calendar"`
	// RequiredRows counts the closed bars of the decision timeframe that the plan reads exactly (not as-of);
	// MisalignedRows those that end off the decision grid, so that no decision can ever see them as its bar; Share is
	// their ratio, Threshold the share that makes it an error.
	RequiredRows   int     `json:"required_rows"`
	MisalignedRows int     `json:"misaligned_rows"`
	Share          float64 `json:"share"`
	Threshold      float64 `json:"threshold"`
	// ExpectedPhase and FoundPhase describe where bars end: the time of day (UTC) of the grid time following the
	// first offending bar against that bar's end, and FoundOffsetMS how far after the last grid time it ends.
	ExpectedPhase string        `json:"expected_phase"`
	FoundPhase    string        `json:"found_phase"`
	FoundOffsetMS int64         `json:"found_offset_ms"`
	Samples       []GridSample  `json:"samples"`
	Streams       []GridStreams `json:"streams"`
}

// GridSample is one offending row: the end of the bar found, its distance after the last grid time at or before it
// and the next grid time (the decision that would have had to see it).
type GridSample struct {
	SID       int32  `json:"sid"`
	Symbol    string `json:"symbol,omitempty"`
	Source    string `json:"source"`
	Timeframe string `json:"timeframe"`
	FoundEnd  int64  `json:"found_end"`
	OffsetMS  int64  `json:"offset_ms"`
	NextGrid  int64  `json:"next_grid"`
}

// GridStreams counts the misaligned rows of one source and timeframe.
type GridStreams struct {
	Source         string `json:"source"`
	Timeframe      string `json:"timeframe"`
	MisalignedRows int    `json:"misaligned_rows"`
}

// HasError reports whether an issue of error severity is present.
func HasError(issues []Issue) bool {
	for _, issue := range issues {
		if issue.Severity == IssueError {
			return true
		}
	}
	return false
}
