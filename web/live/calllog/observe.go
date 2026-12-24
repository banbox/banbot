package calllog

import (
	"context"
	"encoding/json"
	"regexp"
	"slices"
	"strings"
	"unicode"

	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
)

const (
	maxToolRunes   = 64
	maxClientRunes = 64
	maxErrorRunes  = 200
)

// Client names the connection behind a request, for the record. It grants nothing.
type Client struct {
	KeyID string
	// Label is the label of the API key, or the name the client reported about itself.
	Label string
}

type clientKey struct{}

// WithClient attaches the connection to a request; ContextKey serves transports that carry request values.
func WithClient(ctx context.Context, c Client) context.Context {
	return context.WithValue(ctx, clientKey{}, c)
}

// ContextKey is the key WithClient stores under.
var ContextKey any = clientKey{}

// Observer records the calls of a registry under the account of their principal; calls without one are
// not recorded.
func (l *Log) Observer() mcp.CallObserver {
	return func(ctx context.Context, call mcp.CallInfo) {
		p, ok := op.PrincipalFrom(ctx)
		if !ok || p.Account == "" || !l.Enabled() {
			return
		}
		client, _ := ctx.Value(clientKey{}).(Client)
		e := Entry{Account: strings.Clone(p.Account), AtMS: call.Start.UnixMilli(), Tool: toolName(call.Name),
			KeyID: strings.Clone(client.KeyID), Client: clean(client.Label, maxClientRunes), Outcome: "ok",
			DurationMS: call.Duration.Milliseconds()}
		if call.Known {
			e.Level, e.Class = levelName(call.Level), "write"
			if call.Level == mcp.Read {
				e.Class = "read"
			}
		}
		if f := call.Failure; f != nil {
			e.Outcome, e.Error = clean(f.Code, maxToolRunes), errorText(f, call.Args)
		}
		l.Record(e)
	}
}

func levelName(l mcp.Level) string {
	switch l {
	case mcp.Trade:
		return "trade"
	case mcp.Operate:
		return "operate"
	}
	return "read"
}

// toolName keeps the characters a tool name can have; the requested name is client text.
func toolName(name string) string {
	name = strings.Map(func(r rune) rune {
		if r < unicode.MaxASCII && (unicode.IsLetter(r) || unicode.IsDigit(r) || strings.ContainsRune("_.-", r)) {
			return r
		}
		return -1
	}, name[:min(len(name), 4*maxToolRunes)])
	return name[:min(len(name), maxToolRunes)]
}

var (
	secretText = regexp.MustCompile(`bbk_\S*|[A-Za-z0-9_+\-]{32,}(\.[A-Za-z0-9_+\-]+)*`)
	pathText   = regexp.MustCompile(`(^|[\s("'=:])(?:[A-Za-z]:\\|~?/)[^\s"')]*`)
	quotedText = regexp.MustCompile(`"[^"]*"|'[^']*'|` + "`[^`]*`")
	numberText = regexp.MustCompile(`\d+(?:[.,:]\d+)*`)
)

// clean drops control, bidirectional and other invisible characters, masks credentials and bounds the length.
func clean(text string, limit int) string {
	text = text[:min(len(text), 8*limit)]
	text = strings.ToValidUTF8(text, "")
	text = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) || unicode.Is(unicode.Cf, r) || unicode.Is(unicode.Zl, r) || unicode.Is(unicode.Zp, r) {
			return -1
		}
		return r
	}, text)
	text = strings.TrimSpace(secretText.ReplaceAllString(text, "…"))
	if runes := []rune(text); len(runes) > limit {
		text = string(runes[:limit])
	}
	return text
}

// refusals are the codes whose reason the server writes to say why it refused. Every other failure text
// can echo arguments or backend errors, so only the name of the failing field is kept for those.
var refusals = []string{mcp.CodeForbidden, mcp.CodeUnauthorized, mcp.CodeRateLimited, mcp.CodeConflict, mcp.CodeInProgress}

func errorText(f *mcp.ToolError, args json.RawMessage) string {
	if !slices.Contains(refusals, f.Code) {
		if f.Field == "" {
			return ""
		}
		return "field: " + clean(toolName(f.Field), maxToolRunes)
	}
	reason, _, _ := strings.Cut(f.Reason, "\n")
	reason = reason[:min(len(reason), 4*maxErrorRunes)]
	var value any
	if json.Unmarshal(args, &value) == nil {
		values := stringValues(value, nil)
		// longest first, so a value is not left half masked by a shorter one inside it
		slices.SortFunc(values, func(a, b string) int { return len(b) - len(a) })
		for _, s := range values {
			reason = strings.ReplaceAll(reason, s, "…")
		}
	}
	reason = quotedText.ReplaceAllString(reason, "…")
	reason = pathText.ReplaceAllString(reason, "$1…")
	reason = clean(reason, maxErrorRunes)
	return numberText.ReplaceAllString(reason, "#")
}

// stringValues collects the string arguments long enough to be worth masking.
func stringValues(value any, out []string) []string {
	switch v := value.(type) {
	case string:
		if len(v) >= 3 {
			out = append(out, v)
		}
	case []any:
		for _, item := range v {
			out = stringValues(item, out)
		}
	case map[string]any:
		for _, item := range v {
			out = stringValues(item, out)
		}
	}
	return out
}
