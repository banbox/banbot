package mcp

import (
	"context"
	"encoding/json"

	protocol "github.com/modelcontextprotocol/go-sdk/mcp"
)

type progressKey struct{}

func withProgress(ctx context.Context, req *protocol.CallToolRequest) context.Context {
	token := req.Params.GetProgressToken()
	switch token.(type) {
	case string, float64, json.Number, int, int64:
		return context.WithValue(ctx, progressKey{}, req)
	default:
		return ctx
	}
}

func HasProgress(ctx context.Context) bool {
	_, ok := ctx.Value(progressKey{}).(*protocol.CallToolRequest)
	return ok
}

func NotifyProgress(ctx context.Context, progress, total float64, message string) error {
	req, ok := ctx.Value(progressKey{}).(*protocol.CallToolRequest)
	if !ok {
		return nil
	}
	return req.Session.NotifyProgress(ctx, &protocol.ProgressNotificationParams{
		ProgressToken: req.Params.GetProgressToken(),
		Progress:      progress,
		Total:         total,
		Message:       message,
	})
}
