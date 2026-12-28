package orders

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/live/portfolio"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

type Orders struct {
	*common.Core
	*portfolio.Portfolio

	keyMu    sync.Mutex
	keyCalls map[string][]time.Time
	// downloads names who started each statement download of this run, by source and download ID.
	downloads map[string]string
}

// keyLimit bounds what one paired API key may ask of the exchange without any approval.
func keyLimit(name string) (calls int, window time.Duration) {
	switch name {
	case "refresh_wallet":
		return 6, time.Minute
	case "start_trade_download":
		return 10, time.Hour
	}
	return 0, 0
}

// limitKey holds a paired key to the operate level and, for the calls keyLimit names, to its hourly or
// minute budget. A person is judged by the account role of the route.
func (h *Orders) limitKey(ctx context.Context, name string) error {
	p, _ := op.PrincipalFrom(ctx)
	if p.KeyID == "" {
		return nil
	}
	if p.Level < mcp.Operate {
		return &mcp.ToolError{Code: mcp.CodeForbidden, Stage: "authorization", Field: "level", Reason: "an AI client key needs the operate level for this"}
	}
	calls, window := keyLimit(name)
	if calls == 0 {
		return nil
	}
	h.keyMu.Lock()
	defer h.keyMu.Unlock()
	now, id := time.Now(), name+" "+p.KeyID
	recent := slices.DeleteFunc(h.keyCalls[id], func(at time.Time) bool { return now.Sub(at) >= window })
	if len(recent) >= calls {
		h.keyCalls[id] = recent
		return &mcp.ToolError{Code: mcp.CodeRateLimited, Stage: "rate_limit", Reason: "this AI client key called " + name + " too often",
			Retryable: true, RetryAfterMS: (window - now.Sub(recent[0])).Milliseconds()}
	}
	if h.keyCalls == nil {
		h.keyCalls = make(map[string][]time.Time)
	}
	h.keyCalls[id] = append(recent, now)
	return nil
}

// noteDownload records the principal that started a statement download, from the reply that names its ID.
func (h *Orders) noteDownload(ctx context.Context, source string, reply json.RawMessage) {
	p, _ := op.PrincipalFrom(ctx)
	id := downloadID(reply)
	if id == "" {
		return
	}
	log.Info("statement download started", zap.String("by", p.User), zap.String("source", source), zap.String("id", id))
	h.keyMu.Lock()
	defer h.keyMu.Unlock()
	if h.downloads == nil {
		h.downloads = make(map[string]string)
	}
	h.downloads[source+" "+id] = strings.Clone(p.User)
}

// ownDownload refuses a paired key the link of a statement it did not start. A person may read any.
func (h *Orders) ownDownload(ctx context.Context, source, id string) error {
	p, _ := op.PrincipalFrom(ctx)
	if p.KeyID == "" {
		return nil
	}
	h.keyMu.Lock()
	defer h.keyMu.Unlock()
	if h.downloads[source+" "+id] != p.User {
		return &mcp.ToolError{Code: mcp.CodeForbidden, Stage: "authorization", Field: "id",
			Reason: "an AI client key reads only the downloads it started, since this process started"}
	}
	return nil
}

// downloadID reads the ID of a started download from the exchange reply, "" when it names none.
func downloadID(reply json.RawMessage) string {
	type named struct {
		ID         any `json:"id"`
		DownloadID any `json:"download_id"`
		Camel      any `json:"downloadId"`
	}
	var out struct {
		named
		Data named `json:"data"`
	}
	dec := json.NewDecoder(bytes.NewReader(reply))
	dec.UseNumber()
	if dec.Decode(&out) != nil {
		return ""
	}
	for _, v := range []any{out.ID, out.DownloadID, out.Camel, out.Data.ID, out.Data.DownloadID, out.Data.Camel} {
		switch id := v.(type) {
		case string:
			if id != "" {
				return id
			}
		case json.Number:
			return id.String()
		}
	}
	return ""
}
