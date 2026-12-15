package deploy

import (
	"mime"
	"net"
	"net/url"
	"strings"

	"github.com/banbox/banbot/web/base"
)

// Summary is the run view an agent gets: no log tail, journal or failure text.
type Summary struct {
	ID      string `json:"id"`
	Account string `json:"account"`
	// Markets are the market labels of a multi-market run (empty for a single-market run).
	Markets  []string `json:"markets,omitempty"`
	Status   string   `json:"status"`
	ExitCode *int     `json:"exit_code,omitempty"`
}

// Summary reduces the run to what an agent may see.
func (r Run) Summary() Summary {
	summary := Summary{ID: r.ID, Account: r.Account, Status: r.Status, ExitCode: r.ExitCode}
	if len(r.Markets) > 1 {
		for _, market := range r.Markets {
			summary.Markets = append(summary.Markets, market.Label)
		}
	}
	return summary
}

// Summaries lists the latest runs as agent views.
func Summaries(runs []Run) []Summary {
	out := make([]Summary, len(runs))
	for i, run := range runs {
		out[i] = run.Summary()
	}
	return out
}

// Request facts the deployment guard judges; the adapter reads them off its transport.
type LocalRequest struct {
	Host        string // Host header, with port
	RemoteLocal bool   // the peer address is loopback
	Origin      string // Origin header, empty when absent
	Scheme      string // scheme of this request
	Post        bool
	ContentType string
	BodyLen     int
}

// Allow judges a request to the deployment routes: loopback only, same origin, small JSON bodies for
// writes. It returns the HTTP status to refuse with, or 0.
func (r LocalRequest) Allow() int {
	hostname, _, err := net.SplitHostPort(r.Host)
	if err != nil {
		hostname = r.Host
	}
	if !base.IsLoopbackHost(hostname) || !r.RemoteLocal {
		return 403
	}
	if r.Origin != "" {
		u, err := url.Parse(r.Origin)
		if err != nil || u.Scheme != r.Scheme || !strings.EqualFold(u.Host, r.Host) {
			return 403
		}
	}
	if r.Post {
		media, _, _ := mime.ParseMediaType(r.ContentType)
		if media != "application/json" || r.BodyLen > 4096 {
			return 400
		}
	}
	return 0
}
