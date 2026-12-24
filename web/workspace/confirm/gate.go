package confirm

import (
	"context"

	"github.com/banbox/banbot/web/mcp"
)

type inUIKey struct{}

// InUI marks the calls of the built-in browser assistant, whose user confirms in the conversation: it
// keeps the confirm=true contract. Every unmarked call is treated as an MCP client's.
func InUI(ctx context.Context) context.Context { return context.WithValue(ctx, inUIKey{}, true) }

// IsInUI reports whether the call carries the InUI mark.
func IsInUI(ctx context.Context) bool {
	on, _ := ctx.Value(inUIKey{}).(bool)
	return on
}

// Describe reads the current target of a call: preview is what the person is shown, state is what must be
// unchanged when the call runs.
type Describe func() (preview map[string]any, state any, err error)

// Call is one destructive tool call.
type Call struct {
	Tool string
	// Args are the arguments of the call with Confirm and confirm_id cleared.
	Args any
	// Confirm and ID are the confirm and confirm_id arguments.
	Confirm  bool
	ID       string
	Describe Describe
}

// Prompt is the reply of a call that did not run.
type Prompt struct {
	ID          string
	URL         string
	ExpiresAtMS int64
	Preview     map[string]any
	Next        string
}

const inUINext = "ask the user to approve, then repeat the call with confirm=true and the same idempotency_key"

// Ask returns the prompt of a call that may not run yet, or nil when the caller may proceed to Redeem.
// It changes nothing but the pending confirmations.
func (s *Store) Ask(ctx context.Context, c Call) (*Prompt, error) {
	if IsInUI(ctx) {
		if c.Confirm {
			return nil, nil
		}
		preview, _, err := c.Describe()
		if err != nil {
			return nil, err
		}
		return &Prompt{Preview: preview, Next: inUINext}, nil
	}
	if c.Confirm {
		return nil, &mcp.ToolError{Code: mcp.CodeForbidden, Stage: "confirmation", Field: "confirm",
			Reason: "confirm=true is not accepted from MCP clients: a person approves this action in the Banbot Web UI",
			Next:   "Call without confirm to get confirm_id and confirm_url, ask the user to approve there, then repeat the identical call with confirm_id."}
	}
	if !s.Enabled() {
		return nil, &mcp.ToolError{Code: mcp.CodeForbidden, Stage: "confirmation",
			Reason: "this action needs approval in the Web UI, which this process does not serve",
			Next:   "Tell the user to connect this client to a running `bot web` server, or to do the action themselves with the Web UI or the bot CLI."}
	}
	if c.ID != "" {
		return nil, nil
	}
	preview, state, err := c.Describe()
	if err != nil {
		return nil, err
	}
	item, err := s.Request(c.Tool, c.Args, state, preview)
	if err != nil {
		return nil, err
	}
	url := URLBase + item.ID
	return &Prompt{ID: item.ID, URL: url, ExpiresAtMS: item.ExpiresAtMS, Preview: preview,
		Next: "Nothing was changed. Ask the user to review and approve this in the Banbot Web UI at " + url +
			" (a path on the `bot web` address). After they approve, repeat the identical call with confirm_id. You cannot approve it yourself."}, nil
}

// Run consumes the approval of the call just before it executes. Call it inside the idempotent section, so a
// replay of an executed call needs no second approval.
func (s *Store) Run(ctx context.Context, c Call) error {
	if IsInUI(ctx) {
		return nil
	}
	return s.Redeem(c.ID, c.Tool, c.Args, func() (any, error) {
		_, state, err := c.Describe()
		return state, err
	})
}

// Fields adds the prompt to the reply map of a tool; a preview the tool already reports is kept.
func (p *Prompt) Fields(out map[string]any) map[string]any {
	out["confirmation_required"] = true
	out["next"] = p.Next
	if _, ok := out["preview"]; !ok {
		out["preview"] = p.Preview
	}
	if p.ID != "" {
		out["confirm_id"], out["confirm_url"], out["expires_at_ms"] = p.ID, p.URL, p.ExpiresAtMS
	}
	return out
}
