package inspect

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"time"
)

type Report struct {
	Node        string    `json:"node"`
	Account     string    `json:"account"`
	SnapshotAt  time.Time `json:"snapshot_at"`
	Findings    []Finding `json:"findings"`
	Unavailable []Finding `json:"unavailable"`
	Summary     string    `json:"summary,omitempty"`
}

type Finding struct {
	Code  string `json:"code"`
	Count int    `json:"count"`
	Path  string `json:"path"`
}

var findingPaths = map[string]string{
	"market_stale":     "/dash/exec",
	"data_gap":         "/dash/series",
	"strategy_stalled": "/dash/exec",
	"reconciliation":   "/dash/exec",
	"circuit_breaker":  "/dash/risk",
	"order_pending":    "/dash/exec",
	"audit_dropped":    "/dash/audit",
	"disk_low":         "/dash/log",
	"log_unhealthy":    "/dash/log",
	"node_unreachable": "/dash/inspect",
}

// KnownCode reports whether the inspector defines this finding code.
func (f Finding) KnownCode() bool {
	_, ok := findingPaths[f.Code]
	return ok
}

func (r *Report) add(code string, count int, unavailable bool) {
	if count <= 0 {
		return
	}
	list := &r.Findings
	if unavailable {
		list = &r.Unavailable
	}
	*list = append(*list, Finding{Code: code, Count: count, Path: findingPaths[code]})
}

// ResultFilename maps account identifiers to a single safe path component.
func ResultFilename(account string) string {
	return fmt.Sprintf("%x.json", sha256.Sum256([]byte(account)))
}

type target struct {
	Node
	token  string
	client *http.Client
}

var tokenPattern = regexp.MustCompile(`^[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+$`)

func (t target) get(ctx context.Context, path string, query url.Values, dest any) error {
	// Only the polling code chooses the fixed route. Values are encoded as query parameters.
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, t.Origin+path+"?"+query.Encode(), nil)
	if err != nil {
		return errors.New("cannot create inspection request")
	}
	req.Header.Set("X-Authorization", "Bearer "+t.token)
	req.Header.Set("X-Account", t.Account)
	res, err := t.client.Do(req)
	if err != nil {
		return errors.New("inspection request failed")
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("inspection endpoint returned HTTP %d", res.StatusCode)
	}
	const maxResponseBytes = 4 << 20
	body, err := io.ReadAll(io.LimitReader(res.Body, maxResponseBytes+1))
	if err != nil || len(body) > maxResponseBytes || json.Unmarshal(body, dest) != nil {
		return errors.New("invalid inspection response")
	}
	return nil
}

type Alert struct {
	Node, Account string
	SnapshotAt    time.Time
	Finding
	Link string
}

type Options struct {
	Notify    func(Alert)
	Summarize func(context.Context, []Finding) string
	OnError   func(error)
}

type Runner struct {
	config    Config
	targets   []target
	options   Options
	sent      map[alertKey]time.Time
	transport *http.Transport
}

type alertKey struct {
	node, account, code string
}

func NewRunner(cfg Config, options Options) (*Runner, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	transport := &http.Transport{
		ResponseHeaderTimeout: cfg.Timeout,
		TLSHandshakeTimeout:   cfg.Timeout,
		IdleConnTimeout:       30 * time.Second,
	}
	client := &http.Client{
		Transport: transport, Timeout: cfg.Timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	r := &Runner{config: cfg, options: options, sent: make(map[alertKey]time.Time), transport: transport}
	for _, node := range cfg.Nodes {
		token := os.Getenv(node.TokenEnv)
		if len(token) > 4096 || !tokenPattern.MatchString(token) {
			return nil, fmt.Errorf("missing or invalid JWT environment value for node %q", node.ID)
		}
		r.targets = append(r.targets, target{Node: node, token: token, client: client})
	}
	return r, nil
}

// Run performs an immediate sweep, then waits the configured interval between sweeps.
func (r *Runner) Run(ctx context.Context, once bool) error {
	defer r.transport.CloseIdleConnections()
	for ctx.Err() == nil {
		err := r.sweep(ctx)
		if once {
			return err
		}
		if err != nil && r.options.OnError != nil {
			r.options.OnError(err)
		}
		timer := time.NewTimer(r.config.Interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
	return nil
}

func (r *Runner) sweep(ctx context.Context) error {
	var failures []error
	for _, t := range r.targets {
		if ctx.Err() != nil {
			break
		}
		probeCtx, cancel := context.WithTimeout(ctx, r.config.Timeout)
		report := t.collect(probeCtx, time.Now().UTC(), r.config.OrderAge, r.config.DiskMinFreePercent)
		cancel()
		if ctx.Err() != nil {
			break
		}
		if r.options.Summarize != nil && len(report.Findings) > 0 {
			modelCtx, done := context.WithTimeout(ctx, r.config.Timeout)
			report.Summary = r.options.Summarize(modelCtx, report.Findings)
			done()
		}
		if report.Findings == nil {
			report.Findings = []Finding{}
		}
		if report.Unavailable == nil {
			report.Unavailable = []Finding{}
		}
		if err := writeReport(t.ResultsDir, report); err != nil {
			failures = append(failures, fmt.Errorf("cannot publish inspector result for node %q", t.ID))
		}
		r.notify(t.Node, report)
	}
	return errors.Join(failures...)
}

func (r *Runner) notify(node Node, report Report) {
	if r.options.Notify == nil {
		return
	}
	active := make(map[string]bool, len(report.Findings)+len(report.Unavailable))
	for _, finding := range report.Unavailable {
		active[finding.Code] = true
	}
	for _, finding := range report.Findings {
		active[finding.Code] = true
		key := alertKey{node.ID, node.Account, finding.Code}
		if report.SnapshotAt.Before(node.SilenceUntil) || report.SnapshotAt.Sub(r.sent[key]) < r.config.RepeatAfter {
			continue
		}
		query := url.Values{"account": {node.Account}}
		link := node.Origin + "/dash/inspect?" + query.Encode()
		r.options.Notify(Alert{Node: node.ID, Account: node.Account, SnapshotAt: report.SnapshotAt, Finding: finding, Link: link})
		r.sent[key] = report.SnapshotAt
	}
	for key := range r.sent {
		if key.node == node.ID && key.account == node.Account && !active[key.code] {
			delete(r.sent, key)
		}
	}
}

func writeReport(dir string, report Report) error {
	file, err := os.CreateTemp(dir, ".inspect-*.tmp")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	err = json.NewEncoder(file).Encode(report)
	if err = errors.Join(err, file.Close()); err != nil {
		return err
	}
	return os.Rename(file.Name(), filepath.Join(dir, ResultFilename(report.Account)))
}
