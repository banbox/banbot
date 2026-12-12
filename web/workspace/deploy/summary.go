package deploy

// Summary is the run view an agent gets: no log tail, journal or failure text.
type Summary struct {
	ID       string `json:"id"`
	Account  string `json:"account"`
	Status   string `json:"status"`
	ExitCode *int   `json:"exit_code,omitempty"`
}

// Summary reduces the run to what an agent may see.
func (r Run) Summary() Summary {
	return Summary{ID: r.ID, Account: r.Account, Status: r.Status, ExitCode: r.ExitCode}
}

// Summaries lists the latest runs as agent views.
func Summaries(runs []Run) []Summary {
	out := make([]Summary, len(runs))
	for i, run := range runs {
		out[i] = run.Summary()
	}
	return out
}
