package scriptmcp

import (
	"slices"
	"sync"

	"github.com/banbox/banbot/web/mcp"
)

const ledgerCap = 2048

// Ledger remembers idempotency keys of write tools for the process lifetime.
// A key binds to one fingerprint; the final result is replayed on retries.
type Ledger struct {
	mu      sync.Mutex
	entries map[string]*ledgerEntry
	order   []string
}

type ledgerEntry struct {
	fp     string
	result any
}

// begin returns (replay, true) when the same key already completed with the
// same fingerprint, and a conflict error when the fingerprint differs.
func (l *Ledger) begin(scope, key, fp string) (any, bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.entries == nil {
		l.entries = map[string]*ledgerEntry{}
	}
	id := scope + "\x00" + key
	if e, ok := l.entries[id]; ok {
		if e.fp != fp {
			return nil, false, &mcp.ToolError{Code: mcp.CodeConflict, Stage: "conflict", Field: "idempotency_key", Reason: "key already used with different parameters"}
		}
		if e.result != nil {
			return e.result, true, nil
		}
		return nil, false, nil
	}
	l.entries[id] = &ledgerEntry{fp: fp}
	l.order = append(l.order, id)
	if len(l.order) > ledgerCap {
		delete(l.entries, l.order[0])
		l.order = l.order[1:]
	}
	return nil, false, nil
}

func (l *Ledger) done(scope, key string, result any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if e, ok := l.entries[scope+"\x00"+key]; ok {
		e.result = result
	}
}

// validKey mirrors the live approval key rule: 1-128 bytes, no whitespace or
// control characters.
func validKey(k string) bool {
	if len(k) == 0 || len(k) > 128 {
		return false
	}
	for _, r := range k {
		if r <= ' ' || r == 0x7f {
			return false
		}
	}
	return true
}

// forget releases a key whose call produced no final result (validation
// failure, preview, denial), so a corrected retry may reuse it.
func (l *Ledger) forget(scope, key string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	id := scope + "\x00" + key
	if e, ok := l.entries[id]; ok && e.result == nil {
		delete(l.entries, id)
		l.order = slices.DeleteFunc(l.order, func(s string) bool { return s == id })
	}
}
