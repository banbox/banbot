package mcp

import (
	"context"
	"errors"
	"net/url"
	"strings"
	"testing"

	"github.com/gofiber/fiber/v2"
)

func TestCallFiberQueryBodyHeaderAndLocals(t *testing.T) {
	handler := func(c *fiber.Ctx) error {
		var body map[string]any
		_ = c.BodyParser(&body)
		return c.JSON(fiber.Map{"q": c.Query("a"), "h": c.Get("X-Account"), "l": c.Locals("k"), "b": body["x"], "m": c.Method()})
	}
	got, err := CallFiber(context.Background(), handler, FiberCall{Method: "POST", Query: url.Values{"a": {"1"}},
		Body: map[string]any{"x": "y"}, Header: map[string]string{"X-Account": "acc"}, Locals: map[any]any{"k": "v"}})
	if err != nil {
		t.Fatal(err)
	}
	data := got.(map[string]any)
	if data["q"] != "1" || data["h"] != "acc" || data["l"] != "v" || data["b"] != "y" || data["m"] != "POST" {
		t.Fatalf("handler saw %v", data)
	}
}

func TestCallFiberStatusMapping(t *testing.T) {
	for status, code := range map[int]string{400: CodeInvalidArgument, 403: CodeForbidden, 404: CodeNotFound, 409: CodeConflict, 429: CodeRateLimited, 500: CodeUnavailable} {
		_, err := CallFiber(context.Background(), func(*fiber.Ctx) error {
			return fiber.NewError(status, "bad thing\nsecond line")
		}, FiberCall{})
		var failure *ToolError
		if !errors.As(err, &failure) || failure.Code != code || failure.Reason != "bad thing" {
			t.Fatalf("status %d -> %+v", status, err)
		}
	}
	_, err := CallFiber(context.Background(), func(c *fiber.Ctx) error {
		return c.Status(422).JSON(fiber.Map{"msg": "invalid spec"})
	}, FiberCall{})
	var failure *ToolError
	if !errors.As(err, &failure) || failure.Reason != "invalid spec" {
		t.Fatalf("msg body: %+v", err)
	}
}

func TestCallFiberBoundsResponse(t *testing.T) {
	_, err := CallFiber(context.Background(), func(c *fiber.Ctx) error {
		return c.JSON(fiber.Map{"data": strings.Repeat("x", 4096)})
	}, FiberCall{Max: 1024})
	var failure *ToolError
	if !errors.As(err, &failure) || failure.Code != CodeInvalidArgument || !strings.Contains(failure.Reason, "too large") {
		t.Fatalf("oversized result: %+v", err)
	}
	got, err := CallFiber(context.Background(), func(c *fiber.Ctx) error { return c.SendStatus(204) }, FiberCall{})
	if err != nil || got.(map[string]any)["ok"] != true {
		t.Fatalf("empty body: %v %v", got, err)
	}
}

func TestQueryFromArgs(t *testing.T) {
	type args struct {
		Name  string   `json:"name"`
		Limit int      `json:"limit"`
		On    bool     `json:"on"`
		Tags  []string `json:"tags"`
		Skip  string   `json:"skip"`
		Empty string   `json:"empty"`
	}
	q := QueryFromArgs(args{Name: "a b", Limit: 5, On: true, Tags: []string{"x", "y"}, Skip: "no"}, map[string]string{"name": "n"}, "skip")
	if q.Get("n") != "a b" || q.Get("limit") != "5" || q.Get("on") != "true" || len(q["tags"]) != 2 || q.Has("skip") || q.Has("empty") {
		t.Fatalf("query = %v", q)
	}
}

func TestLabelDescriptionsIsIdempotent(t *testing.T) {
	r := NewRegistry("v", "UTC")
	Register(r, "a", "does a", Read, func(context.Context, struct{}, *Source) (any, error) { return nil, nil })
	r.LabelDescriptions("[live]")
	r.LabelDescriptions("[live]")
	for _, tool := range r.List(Read) {
		if tool.Description != "[live] does a" {
			t.Fatalf("description = %q", tool.Description)
		}
	}
}

func TestIdempotencyReplayConflictAndRetry(t *testing.T) {
	var journal Idempotency
	calls := 0
	run := func() (any, error) { calls++; return calls, nil }
	if _, err := journal.Do("t", "bad key", nil, run); err == nil {
		t.Fatal("invalid key accepted")
	}
	first, _ := journal.Do("t", "k1", map[string]int{"a": 1}, run)
	again, _ := journal.Do("t", "k1", map[string]int{"a": 1}, run)
	if first != again || calls != 1 {
		t.Fatalf("replay re-ran: %v %v calls=%d", first, again, calls)
	}
	if _, err := journal.Do("t", "k1", map[string]int{"a": 2}, run); err == nil {
		t.Fatal("changed parameters accepted")
	}
	// A failure is not remembered so the same key may retry.
	fail := true
	retry := func() (any, error) {
		if fail {
			fail = false
			return nil, errors.New("boom")
		}
		return "ok", nil
	}
	if _, err := journal.Do("t", "k2", nil, retry); err == nil {
		t.Fatal("failure swallowed")
	}
	if got, err := journal.Do("t", "k2", nil, retry); err != nil || got != "ok" {
		t.Fatalf("retry = %v %v", got, err)
	}
	// Journal size is bounded.
	for i := 0; i < idempotencyLimit+10; i++ {
		_, _ = journal.Do("t", "n"+strings.Repeat("x", i%5)+string(rune('a'+i%26))+string(rune('a'+i/26%26)), nil, run)
	}
	if len(journal.items) > idempotencyLimit {
		t.Fatalf("journal grew to %d", len(journal.items))
	}
}
