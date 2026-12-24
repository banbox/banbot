package advice

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/banbox/banbot/biz/control"
	"github.com/banbox/banbot/config"
	llm "github.com/banbox/banbot/llm/advice"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
)

// PushPath is the route of the posture push, relative to the /api/bot group.
const PushPath = "/advice/posture"

const (
	pushInterval = 10 * time.Second
	maxBody      = 16 << 10
	maxAnswer    = 4 << 10
	maxName      = 128
	maxModel     = 200
	maxSource    = 256
)

// PushOps is the only write of the advice. It has no MCP tool: an interactive administrator login of the account
// (a person's browser session or the bot account of a site) is the only caller.
func (a *API) PushOps() []op.Op {
	return []op.Op{common.AccountWriteOp(a.core, "admin", op.Meta{Name: "push_advice_posture", Path: PushPath, Method: "POST",
		Level: op.Trade, NoMCP: true, NoStore: true, MaxBody: maxBody,
		Summary: "Push a market posture computed outside into a dry_run robot (administrator login, posture.source=push)"}, a.push)}
}

// pushAnswer keeps the raw bytes of the answer, so that the core judges exactly what was sent; the embedded
// fields only describe its form.
type pushAnswer struct {
	llm.Answer
	raw json.RawMessage
}

func (p *pushAnswer) UnmarshalJSON(data []byte) error {
	p.raw = append(json.RawMessage(nil), data...)
	return nil
}

type pushUsage struct {
	InTokens  int      `json:"in_tokens" validate:"gte=0"`
	OutTokens int      `json:"out_tokens" validate:"gte=0"`
	CostUSD   *float64 `json:"cost_usd,omitempty" validate:"omitempty,gte=0"`
}

type pushIn struct {
	Policy     string     `json:"policy" validate:"required" jsonschema:"run_policy name the posture applies to"`
	Instrument string     `json:"instrument" validate:"required" jsonschema:"<market>@<symbol>, or * for every instrument of the policy"`
	Answer     pushAnswer `json:"answer" jsonschema:"posture answer: action, allow_long, allow_short, ratio, confidence, reason"`
	TTLMS      int64      `json:"ttl_ms" validate:"gt=0" jsonschema:"validity, at most posture.ttl of the robot"`
	Model      string     `json:"model,omitempty"`
	Usage      *pushUsage `json:"usage,omitempty" jsonschema:"model usage of computing it; absent means unknown"`
	SourceRef  string     `json:"source_ref,omitempty" jsonschema:"origin of the posture, for the record"`
}

// plain reports whether s is bounded text without line breaks and invisible characters.
func plain(s string, limit int) bool { return len(s) <= limit && llm.PlainText(s) }

func (in *pushIn) Validate() error {
	for _, f := range []struct {
		name, value string
		limit       int
	}{{"policy", in.Policy, maxName}, {"instrument", in.Instrument, maxName}, {"model", in.Model, maxModel}, {"source_ref", in.SourceRef, maxSource}} {
		if !plain(f.value, f.limit) {
			return op.Invalid(f.name, "must be plain text of bounded length")
		}
	}
	if len(in.Answer.raw) == 0 || len(in.Answer.raw) > maxAnswer {
		return op.Invalid("answer", "a posture answer of at most 4 KiB is required")
	}
	return nil
}

type pushOut struct {
	ID          string      `json:"id"`
	Status      string      `json:"status"`
	Mode        string      `json:"mode" jsonschema:"shadow records the posture without applying it, push applies it"`
	Verdict     llm.Verdict `json:"verdict"`
	ExpiresAtMS int64       `json:"expires_at_ms"`
}

func refused(code, field, reason string) *mcp.ToolError {
	return &mcp.ToolError{Code: code, Stage: "authorization", Field: field, Reason: reason}
}

// pushSlot is the interval an account is in.
type pushSlot struct {
	at      time.Time
	noticed bool // an attempt too many was audited
}

// allowPush takes the single push attempt of the interval of an account. first tells the first attempt too many, the only
// one that is audited: the audit grows by at most two rows an interval.
func (a *API) allowPush(account string) (retryMS int64, first bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	now := a.now()
	if slot, ok := a.pushed[account]; ok && now.Sub(slot.at) < pushInterval {
		a.pushed[account] = pushSlot{slot.at, true}
		return max((pushInterval - now.Sub(slot.at)).Milliseconds(), 1), !slot.noticed
	}
	a.pushed[account] = pushSlot{at: now}
	return 0, false
}

func (a *API) push(ctx context.Context, account string, in pushIn) (pushOut, error) {
	p, _ := op.PrincipalFrom(ctx)
	// The role check of the operation lets callers without roles (MCP, embedding) pass, so it is repeated here
	// for a fresh interactive login.
	if !p.Verified || !strings.EqualFold(p.Roles[account], "admin") {
		return pushOut{}, refused(mcp.CodeForbidden, "role", "an interactive administrator login of the account is required")
	}
	// both outlive the request in the audit record and the decision
	account, user := strings.Clone(account), strings.Clone(p.User)
	entry := control.RemoteAdviceAudit{Policy: strings.Clone(in.Policy), Instrument: strings.Clone(in.Instrument)}
	// every attempt counts, also one that is refused below
	if wait, first := a.allowPush(account); wait > 0 {
		if first {
			a.core.Remote.RecordAdvicePush(account, user, "rate_limited", entry)
		}
		return pushOut{}, &mcp.ToolError{Code: mcp.CodeRateLimited, Stage: "rate_limit", Reason: "one posture push per 10 seconds",
			Retryable: true, RetryAfterMS: wait}
	}
	rec, err := a.pushPosture(account, in)
	entry.DecisionID = rec.ID
	if err != nil {
		a.core.Remote.RecordAdvicePush(account, user, "refused", entry)
		return pushOut{}, err
	}
	entry.Verdict = &control.RemoteAdviceVerdict{AllowLong: rec.Verdict.AllowLong, AllowShort: rec.Verdict.AllowShort, Ratio: rec.Verdict.Ratio}
	entry.ReplacedID, entry.Looser = rec.ReplacedID, rec.Looser
	a.core.Remote.RecordAdvicePush(account, user, "recorded", entry)
	return pushOut{ID: rec.ID, Status: string(rec.Status), Mode: string(rec.Mode), Verdict: rec.Verdict, ExpiresAtMS: rec.ExpiresAtMS}, nil
}

// pushPosture returns what was recorded, also together with an error.
func (a *API) pushPosture(account string, in pushIn) (llm.Pushed, error) {
	var none llm.Pushed
	// dry_run is checked here as well as by the service: a real or testnet run never takes a pushed posture
	cfg := a.core.ConfigView()
	if state := a.core.Deps.Core; state == nil || !state.IsLive() || state.IsReal() || cfg == nil {
		return none, refused(mcp.CodeForbidden, "env", "postures are pushed into dry_run robots only")
	}
	if env := cfg.Env; env == "prod" || env == "test" {
		return none, refused(mcp.CodeForbidden, "env", "postures are pushed into dry_run robots only")
	}
	svc := a.service()
	if svc == nil || cfg.AIAdvice == nil || cfg.AdviceMode() == config.AdviceOff {
		return none, &mcp.ToolError{Code: mcp.CodeConflict, Stage: "state", Field: "advice", Reason: "ai_advice is not enabled on this robot"}
	}
	if cfg.AIAdvice.PostureSource() != config.PosturePush {
		return none, &mcp.ToolError{Code: mcp.CodeConflict, Stage: "state", Field: "advice", Reason: "ai_advice.posture.source is not push"}
	}
	_, ttl, err := cfg.AIAdvice.PostureTimes()
	if err != nil {
		return none, unavailable("ai_advice.posture is not valid")
	}
	if in.TTLMS > ttl.Milliseconds() {
		return none, op.Invalid("ttl_ms", "must be at most "+ttl.String())
	}
	pushed := llm.PushedPosture{Policy: in.Policy, Account: account, Instrument: in.Instrument, Answer: in.Answer.raw,
		TTL: time.Duration(in.TTLMS) * time.Millisecond, Model: in.Model, SourceRef: in.SourceRef}
	if u := in.Usage; u != nil {
		pushed.InTokens, pushed.OutTokens, pushed.UsageKnown, pushed.CostUSD = u.InTokens, u.OutTokens, true, u.CostUSD
	}
	rec, err := svc.PushPosture(pushed)
	switch {
	case err != nil && rec.Status == llm.StatusInvalid:
		return rec, op.Invalid("answer", rec.Error)
	case err != nil:
		return rec, unavailable("the posture was not accepted")
	}
	return rec, nil
}
