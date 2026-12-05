package dev

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"time"
)

var deployDiagnostics = [...]struct {
	message string
	markers []string
}{
	{"Dashboard port is already in use.", []string{"address already in use"}},
	{"Dashboard listener failed.", []string{"run api fail", "failed to listen:"}},
	{"Dashboard assets could not be loaded.", []string{"download failed with status:", "dist.zip:"}},
	{"Execution Hub connection or registration failed.", []string{"dial unix ", "hub robot:", "hub rpc:"}},
	{"Database connection failed.", []string{"failed to connect to", "password authentication failed", "sqlstate 28p01"}},
	{"Robot configuration or strategy was rejected.", []string{"badconfig", "bad config", "unknown strategy", "invalid config"}},
	{"Robot encountered a panic.", []string{"banbot panic raw stack:", "panic:"}},
}

type deployOutput struct {
	diagnostics atomic.Uint32
	bound       chan struct{}
}

type deployStream struct {
	output  *deployOutput
	address string
	line    [4096]byte
	n       int
	skip    bool
}

// Inspect complete, bounded lines and retain only diagnostic flags.
func (s *deployStream) Write(p []byte) (int, error) {
	written := len(p)
	for len(p) > 0 {
		line, rest, complete := bytes.Cut(p, []byte{'\n'})
		if len(line) > len(s.line)-s.n {
			s.skip = true
		}
		if !s.skip {
			s.n += copy(s.line[s.n:], line)
		}
		if complete {
			s.flush()
		}
		p = rest
	}
	return written, nil
}

func (s *deployStream) flush() {
	if !s.skip && s.n > 0 {
		line := strings.TrimSpace(string(s.line[:s.n]))
		// Fiber's address row is emitted by Listen after the socket is bound.
		if s.address != "" && strings.HasPrefix(line, "│ ") && strings.HasSuffix(line, " │") &&
			strings.TrimSpace(strings.Trim(line, "│")) == s.address {
			select {
			case <-s.output.bound:
			default:
				close(s.output.bound)
			}
		}
		lower := strings.ToLower(line)
		for i, diagnostic := range deployDiagnostics {
			for _, marker := range diagnostic.markers {
				if strings.Contains(lower, marker) {
					s.output.diagnostics.Or(1 << i)
					break
				}
			}
		}
	}
	clear(s.line[:s.n])
	s.n, s.skip = 0, false
}

func (m *deployManager) awaitDashboard(child *deployChild, address string) {
	timeout := m.startupTimeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	select {
	case <-child.done:
		return
	case <-ctx.Done():
		m.dashboardTimedOut(child)
		return
	case <-child.output.bound:
	}
	client := &http.Client{
		Transport: &http.Transport{DisableKeepAlives: true},
		Timeout:   500 * time.Millisecond,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		if deployPing(ctx, client, address+"/api/ping") {
			m.mu.Lock()
			run := m.runs[child.id]
			if m.active == child && run.Status == deployStarting {
				run.Status = deployRunning
				m.runs[child.id] = run
			}
			m.mu.Unlock()
			return
		}
		select {
		case <-child.done:
			return
		case <-ctx.Done():
			m.dashboardTimedOut(child)
			return
		case <-ticker.C:
		}
	}
}

func (m *deployManager) dashboardTimedOut(child *deployChild) {
	m.mu.Lock()
	defer m.mu.Unlock()
	run := m.runs[child.id]
	if m.active != child || run.Status != deployStarting {
		return
	}
	run.StartupTimedOut = true
	run.Failure = deployTimeoutError
	m.runs[child.id] = run
	if err := m.stopLocked(child.id); err != nil {
		run.Failure += ": " + err.Error()
		m.runs[child.id] = run
	}
}

func deployPing(ctx context.Context, client *http.Client, url string) bool {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return false
	}
	response, err := client.Do(request)
	if err != nil {
		return false
	}
	defer response.Body.Close()
	data, err := io.ReadAll(io.LimitReader(response.Body, 1025))
	var ping struct {
		Status string `json:"status"`
	}
	return err == nil && response.StatusCode == http.StatusOK && len(data) <= 1024 &&
		json.Unmarshal(data, &ping) == nil && ping.Status == "pong"
}
