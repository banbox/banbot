package agent

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"

	"github.com/banbox/banbot/web/mcp"
	"github.com/cloudwego/eino/schema"
)

const previewLifetime = 2 * time.Minute

type pendingWrite struct {
	actor, account string
	name           string
	level          mcp.Level
	args           json.RawMessage
	expires        time.Time
}

func (s *Server) call(ctx context.Context, access Access, available map[string]mcp.Tool, call schema.ToolCall) (mcp.Result, string) {
	name := call.Function.Name
	args := json.RawMessage(call.Function.Arguments)
	tool, ok := available[name]
	if !ok {
		return rejected("tool is unavailable"), ""
	}
	if !access.Live || tool.Level == mcp.Read {
		return access.Registry.Call(ctx, access.Level, name, args), ""
	}
	if tool.InputSchema.Properties["confirm"] == nil {
		return rejected("tool does not support preview and confirmation"), ""
	}
	var object map[string]json.RawMessage
	if json.Unmarshal(args, &object) != nil || object == nil {
		return rejected("expected a JSON object"), ""
	}
	// encoding/json matches struct fields case-insensitively. Strip all aliases
	// before canonicalizing the model's arguments.
	for k := range object {
		if strings.EqualFold(k, "confirm") {
			delete(object, k)
		}
	}
	args, _ = json.Marshal(object)
	preview := access.Registry.Call(ctx, access.Level, name, args)
	if preview.Error != nil {
		return preview, ""
	}
	impact, ok := preview.Data.(map[string]any)
	if !ok || impact["confirmation_required"] != true || impact["account"] != access.Account {
		return rejected("tool did not return an impact preview"), ""
	}
	if raw, err := json.Marshal(preview); err != nil || len(raw) > maxResult {
		return rejected("impact preview is unavailable"), ""
	}
	object["confirm"] = json.RawMessage("true")
	confirmed, _ := json.Marshal(object)
	token := s.remember(pendingWrite{
		actor: access.Actor, account: access.Account, name: name, level: tool.Level, args: confirmed,
	})
	if token == "" {
		return rejected("preview capacity reached"), ""
	}
	return preview, token
}

func rejected(reason string) mcp.Result {
	return mcp.Result{Error: &mcp.ToolError{Stage: "confirmation", Reason: reason}}
}

func (s *Server) remember(p pendingWrite) string {
	if p.actor == "" || p.account == "" {
		return ""
	}
	var nonce [32]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return ""
	}
	token := hex.EncodeToString(nonce[:])
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	for k, item := range s.pending {
		if !now.Before(item.expires) {
			delete(s.pending, k)
		}
	}
	if len(s.pending) >= 256 {
		return ""
	}
	p.expires = now.Add(previewLifetime)
	s.pending[token] = p
	return token
}

func (s *Server) take(access Access, token string) (pendingWrite, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.pending[token]
	if !ok || !access.Live || p.account != access.Account || p.actor != access.Actor ||
		p.level > access.Level || !time.Now().Before(p.expires) {
		return pendingWrite{}, false
	}
	delete(s.pending, token)
	return p, true
}
