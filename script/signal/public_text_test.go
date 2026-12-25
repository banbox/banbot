package signal

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/banbox/banbot/internal/botstatus"
	"github.com/banbox/banexg/errs"
)

func leaks(t *testing.T, what string, v any) {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{`\n  at `, "goroutine ", ".go:", "/Users/", "/Volumes/", "/home/", "/var/", "/private/"} {
		if strings.Contains(string(raw), bad) {
			t.Errorf("%s keeps %q: %s", what, bad, raw)
		}
	}
}

// Every structured event a user reads takes an error with a stack and a host path and keeps neither.
func TestStructuredEventsDropStacksAndHostPaths(t *testing.T) {
	cause := errs.NewMsg(errs.CodeRunTime, "open /Users/someone/bot/lease.json: denied")
	events := []Event{
		{Kind: EventProtectionLost, Message: "lost: " + cause.Error(), Detail: failureDetail("script_failed", cause)},
		{Kind: EventState, Detail: map[string]any{"error": cause, "errors": []string{cause.Error()}, "rows": []map[string]any{{"reason": cause.Error()}}}},
		{Kind: EventStopEditFailed, Detail: map[string]any{"reason": cause.Error(), "trace": "boom\n\ngoroutine 7 [running]:\nmain.x()"}},
	}
	journals := map[string]EventJournal{"memory": &MemJournal{}}
	file, err := OpenFileJournal(t.TempDir(), func() int64 { return 1 })
	if err != nil {
		t.Fatal(err)
	}
	journals["file"] = file
	for name, journal := range journals {
		for _, ev := range events {
			if _, err := journal.Append(ev); err != nil {
				t.Fatal(err)
			}
		}
		stored, err := journal.After(0, 10)
		if err != nil || len(stored) != len(events) {
			t.Fatal(stored, err)
		}
		leaks(t, name+" journal", stored)
	}
	for _, ev := range events {
		leaks(t, "host journal event", publicEvent(ev))
	}
	var sent []Message
	r := &Runner{}
	r.opt.Notify = func(m Message) { sent = append(sent, m) }
	r.deliver(Message{Text: cause.Error(), Fields: map[string]any{"error": cause.Error()}})
	leaks(t, "notification", sent)
	board := botstatus.New("", nil)
	board.Set(botstatus.RoundSkipped, "", cause.Error(), map[string]any{"error": cause.Error()})
	leaks(t, "status condition", board.Conditions())
}
