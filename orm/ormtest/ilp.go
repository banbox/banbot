package ormtest

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// ilpServer is a QuestDB HTTP endpoint that records the line protocol bodies it receives.
type IlpServer struct {
	*httptest.Server
	Mu     sync.Mutex
	Bodies []string
	Status int
}

func NewILPServer(t testing.TB) *IlpServer {
	s := &IlpServer{Status: http.StatusNoContent}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		s.Mu.Lock()
		defer s.Mu.Unlock()
		if r.URL.Path != "/write" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		s.Bodies = append(s.Bodies, string(body))
		w.WriteHeader(s.Status)
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *IlpServer) Lines() []string {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	var out []string
	for _, b := range s.Bodies {
		out = append(out, strings.Split(strings.TrimSpace(b), "\n")...)
	}
	return out
}

type SliceSource struct {
	Rows [][]any
	idx  int
}

func (s *SliceSource) Next() bool { s.idx++; return s.idx <= len(s.Rows) }

func (s *SliceSource) Fill(dst []any) {
	copy(dst, s.Rows[s.idx-1])
}

func (s *SliceSource) Err() error { return nil }

func IlpBenchRows(n int) [][]any {
	ts := time.UnixMilli(1_700_000_000_000).UTC()
	rows := make([][]any, n)
	for i := range rows {
		f := float64(i)
		rows[i] = []any{int32(1), ts.Add(time.Duration(i) * time.Minute), f, f + 1, f - 1, f + 0.5, f * 10}
	}
	return rows
}

var IlpBenchCols = []string{"sid", "ts", "open", "high", "low", "close", "volume"}
