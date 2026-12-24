// Package confirm holds the research server's pending confirmations of destructive tool calls. A tool
// call of an MCP client creates a pending item; only a person in the Web UI approves it; the client then
// repeats the identical call with the item's ID to run it once.
package confirm

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/web/mcp"
)

const (
	// TTL is how long a pending confirmation can be approved and redeemed.
	TTL = 5 * time.Minute
	// MaxPending bounds the confirmations one process holds.
	MaxPending = 50

	StatusPending  = "pending"
	StatusApproved = "approved"
	statusRejected = "rejected"

	// URLBase is the Web UI address of a pending confirmation, relative to the server.
	URLBase = "/ai#confirm="
	// maxClients bounds the names shown on one item.
	maxClients = 160
)

// Item is one confirmation as the Web UI shows it.
type Item struct {
	ID     string `json:"id"`
	Tool   string `json:"tool"`
	Status string `json:"status"`
	// Client names who asked; ClientVerified means it is the label of the API key, not a self-reported name.
	Client         string         `json:"client,omitempty"`
	ClientVerified bool           `json:"client_verified,omitempty"`
	Preview        map[string]any `json:"preview"`
	CreatedAtMS    int64          `json:"created_at_ms"`
	ExpiresAtMS    int64          `json:"expires_at_ms"`
}

type entry struct {
	Item
	args, state string
}

// Store keeps the pending confirmations in memory. The zero value is ready to use and disabled: it
// accepts no request until a Web UI that can approve them is served.
type Store struct {
	mu      sync.Mutex
	enabled bool
	items   map[string]*entry
	// base is the address of the Web UI, such as http://127.0.0.1:8000.
	base string
	// now replaces the clock in tests.
	now func() time.Time
}

// Enable declares that a person can approve confirmations of this process.
func (s *Store) Enable() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.enabled = true
}

func (s *Store) Enabled() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.enabled
}

// SetBaseURL sets the address of the Web UI that links to a confirmation; it comes from the server's own
// listen settings, never from a request.
func (s *Store) SetBaseURL(base string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.base = base
}

// URL is the Web UI link of a confirmation, relative when the address is unknown.
func (s *Store) URL(id string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.base + URLBase + id
}

// SetClock replaces the clock; nil restores the system clock.
func (s *Store) SetClock(now func() time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.now = now
}

// Digest is the canonical hash of a value: the SHA-256 of its JSON encoding.
func Digest(v any) (string, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// Request files the confirmation of one call: tool, its arguments without the confirmation fields, the
// current state of the target and the preview shown to the person. An identical request that is still
// live returns the same item.
func (s *Store) Request(tool string, args, state any, preview map[string]any) (Item, error) {
	return s.RequestBy(mcp.Caller{}, tool, args, state, preview)
}

// RequestBy is Request with the client that asks, which the person sees.
func (s *Store) RequestBy(caller mcp.Caller, tool string, args, state any, preview map[string]any) (Item, error) {
	argsDigest, err := Digest(args)
	if err != nil {
		return Item{}, err
	}
	stateDigest, err := Digest(state)
	if err != nil {
		return Item{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.clock()
	s.prune(now)
	for _, e := range s.items {
		if e.Tool == tool && e.args == argsDigest && e.state == stateDigest {
			if e.Status == statusRejected {
				return Item{}, rejected()
			}
			e.addClient(caller)
			return e.Item, nil
		}
	}
	if len(s.items) >= MaxPending {
		return Item{}, &mcp.ToolError{Code: mcp.CodeRateLimited, Stage: "confirmation", Reason: "too many confirmations are waiting",
			Retryable: true, RetryAfterMS: TTL.Milliseconds(), Next: "Ask the user to approve or reject the waiting confirmations in the Web UI, or wait for them to expire."}
	}
	e := &entry{Item: Item{ID: rand.Text(), Tool: tool, Status: StatusPending, Preview: preview,
		CreatedAtMS: now.UnixMilli(), ExpiresAtMS: now.Add(TTL).UnixMilli(), Client: caller.Name, ClientVerified: caller.Verified},
		args: argsDigest, state: stateDigest}
	if s.items == nil {
		s.items = make(map[string]*entry)
	}
	s.items[e.ID] = e
	return e.Item, nil
}

// addClient records another client asking for the identical call, so the person sees every requester.
func (e *entry) addClient(caller mcp.Caller) {
	if caller.Name == "" || slices.Contains(strings.Split(e.Client, ", "), caller.Name) {
		return
	}
	names := caller.Name
	if e.Client != "" {
		names = e.Client + ", " + caller.Name
	}
	if len([]rune(names)) <= maxClients {
		e.Client, e.ClientVerified = names, e.ClientVerified && caller.Verified
	}
}

// Redeem consumes an approved confirmation of exactly this call. state reads the current target; a
// different target than the approved one discards the confirmation.
func (s *Store) Redeem(id, tool string, args any, state func() (any, error)) error {
	argsDigest, err := Digest(args)
	if err != nil {
		return err
	}
	// Refuse before reading the target, so an unapproved replay says so.
	if _, err := s.approved(id, tool, argsDigest); err != nil {
		return err
	}
	current, err := state()
	if err != nil {
		if failure := mcp.Classify(err); failure.Code == mcp.CodeNotFound {
			s.discard(id)
			return changed()
		}
		return err
	}
	stateDigest, err := Digest(current)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	e, err := s.lookup(id, tool, argsDigest)
	if err != nil {
		return err
	}
	delete(s.items, id)
	if e.state != stateDigest {
		return changed()
	}
	return nil
}

// List returns the confirmations that wait for a person or for the client, oldest first.
func (s *Store) List() []Item {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.prune(s.clock())
	out := make([]Item, 0, len(s.items))
	for _, e := range s.items {
		if e.Status != statusRejected {
			out = append(out, e.Item)
		}
	}
	slices.SortFunc(out, func(a, b Item) int {
		if d := a.CreatedAtMS - b.CreatedAtMS; d != 0 {
			return int(d)
		}
		if a.ID < b.ID {
			return -1
		}
		return 1
	})
	return out
}

// Decide records the decision of a person. It is reachable only from the Web UI routes, never from a tool.
// A rejected item stays until it expires, so the client cannot file the same request again.
func (s *Store) Decide(id string, approve bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.prune(s.clock())
	e := s.items[id]
	if e == nil || e.Status == statusRejected {
		return &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "confirmation", Field: "id", Reason: "the confirmation expired or was already decided"}
	}
	if approve {
		e.Status = StatusApproved
	} else {
		e.Status = statusRejected
	}
	return nil
}

func (s *Store) approved(id, tool, argsDigest string) (*entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lookup(id, tool, argsDigest)
}

// lookup returns the approved item of the call; the caller holds mu.
func (s *Store) lookup(id, tool, argsDigest string) (*entry, error) {
	s.prune(s.clock())
	e := s.items[id]
	switch {
	case e == nil:
		return nil, &mcp.ToolError{Code: mcp.CodeConflict, Stage: "confirmation", Field: "confirm_id", Reason: "the confirmation expired, was already used or does not exist",
			Next: "Call the tool again without confirm_id to request a new confirmation."}
	case e.Tool != tool || e.args != argsDigest:
		return nil, &mcp.ToolError{Code: mcp.CodeConflict, Stage: "confirmation", Field: "confirm_id", Reason: "the confirmation was issued for a different call",
			Next: "Repeat the identical call that returned this confirm_id, or call without confirm_id to request a new confirmation."}
	case e.Status == statusRejected:
		return nil, rejected()
	case e.Status != StatusApproved:
		return nil, &mcp.ToolError{Code: mcp.CodeForbidden, Stage: "confirmation", Field: "confirm_id", Reason: "the user has not approved this confirmation yet",
			Next: "Ask the user to approve it in the Banbot Web UI at " + s.base + URLBase + id + ", then repeat the identical call."}
	}
	return e, nil
}

func (s *Store) discard(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.items, id)
}

func (s *Store) clock() time.Time {
	if s.now != nil {
		return s.now()
	}
	return time.Now()
}

// prune drops expired items; the caller holds mu.
func (s *Store) prune(now time.Time) {
	for id, e := range s.items {
		if now.UnixMilli() >= e.ExpiresAtMS {
			delete(s.items, id)
		}
	}
}

func rejected() error {
	return &mcp.ToolError{Code: mcp.CodeForbidden, Stage: "confirmation", Reason: "the user rejected this request",
		Next: "Do not repeat or work around it. Ask the user what they want instead."}
}

func changed() error {
	return &mcp.ToolError{Code: mcp.CodeConflict, Stage: "confirmation", Field: "confirm_id", Reason: "the target changed after the confirmation was requested",
		Next: "Look at the target again, then call without confirm_id to request a new confirmation."}
}
