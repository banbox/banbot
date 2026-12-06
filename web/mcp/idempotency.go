package mcp

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
)

const idempotencyLimit = 256

// Idempotency makes write tools idempotent for the life of the process. The
// same key with the same arguments replays the first successful result; the
// same key with other arguments is a conflict. Failed calls are not cached so
// the caller can retry with the same key. The zero value is ready to use.
type Idempotency struct {
	mu    sync.Mutex
	items map[string]idempotencyEntry
	order []string
}

type idempotencyEntry struct {
	digest string
	result any
}

// ValidIdempotencyKey reports whether key is nonempty, at most 128 bytes and
// free of whitespace and control characters.
func ValidIdempotencyKey(key string) bool {
	if key == "" || len(key) > 128 {
		return false
	}
	return !strings.ContainsFunc(key, func(r rune) bool { return r <= ' ' || r == 0x7f })
}

// Do runs run once per (tool, key). Calls are serialized so a replay never
// races its first attempt.
func (c *Idempotency) Do(tool, key string, args any, run func() (any, error)) (any, error) {
	if !ValidIdempotencyKey(key) {
		return nil, &ToolError{Code: CodeInvalidArgument, Stage: "validation", Field: "idempotency_key",
			Reason: "provide a key up to 128 bytes without whitespace or control characters"}
	}
	raw, err := json.Marshal(args)
	if err != nil {
		return nil, &ToolError{Code: CodeInvalidArgument, Stage: "validation", Field: "arguments", Reason: "arguments are not serializable"}
	}
	digest := fmt.Sprintf("%x", sha256.Sum256(raw))
	id := tool + "\x00" + key
	c.mu.Lock()
	defer c.mu.Unlock()
	if prior, ok := c.items[id]; ok {
		if prior.digest != digest {
			return nil, &ToolError{Code: CodeConflict, Stage: "conflict", Field: "idempotency_key", Reason: "key already used with different parameters"}
		}
		return prior.result, nil
	}
	result, err := run()
	if err != nil {
		return nil, err
	}
	if c.items == nil {
		c.items = make(map[string]idempotencyEntry)
	}
	if len(c.order) >= idempotencyLimit {
		delete(c.items, c.order[0])
		c.order = c.order[1:]
	}
	c.items[id] = idempotencyEntry{digest: digest, result: result}
	c.order = append(c.order, id)
	return result, nil
}
