package mcp

import (
	"context"
	"encoding/json"
	"testing"
)

// An observer sees every call, refused ones too, and cannot change or fail any of them.
func TestCallObserverSeesEveryCallWithoutAffectingIt(t *testing.T) {
	r := NewRegistry("v", "UTC")
	Register(r, "read_it", "", Read, func(context.Context, struct{}, *Source) (any, error) { return "data", nil })
	Register(r, "trade_it", "", Trade, func(context.Context, struct{}, *Source) (any, error) { return nil, nil })
	Register(r, "blow_up", "", Read, func(context.Context, struct{}, *Source) (any, error) { panic("boom") })
	var seen []CallInfo
	r.SetCallObserver(func(_ context.Context, call CallInfo) {
		seen = append(seen, call)
		panic("observer failure")
	})
	ctx := t.Context()
	if result := r.Call(ctx, Read, "read_it", nil); result.Error != nil || result.Data != "data" || result.RequestID == "" {
		t.Fatalf("observed call changed: %+v", result)
	}
	if result := r.Call(ctx, Read, "trade_it", nil); result.Error == nil || result.Error.Code != CodeForbidden {
		t.Fatalf("refusal changed: %+v", result)
	}
	r.Call(ctx, Read, "missing", json.RawMessage(`{}`))
	func() {
		defer func() {
			if recover() != "boom" {
				t.Error("the handler panic was swallowed")
			}
		}()
		r.Call(ctx, Read, "blow_up", nil)
	}()
	want := []struct {
		name, code string
		known      bool
	}{{"read_it", "", true}, {"trade_it", CodeForbidden, true}, {"missing", CodeNotFound, false}, {"blow_up", CodeInternal, true}}
	if len(seen) != len(want) {
		t.Fatalf("seen %+v", seen)
	}
	for i, w := range want {
		code := ""
		if seen[i].Failure != nil {
			code = seen[i].Failure.Code
		}
		if seen[i].Name != w.name || code != w.code || seen[i].Known != w.known {
			t.Errorf("%d: %+v", i, seen[i])
		}
	}
}
