package signal

import (
	"errors"

	"github.com/banbox/banbot/script"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// resumeQuietMS is how long a suspended rule must go without an outage failure before it is said to run again: a
// service that is back but still refuses does not produce a notice per attempt.
const resumeQuietMS = 30_000

// Suspend takes a failure of an outage off the rule's count: the script could not do its work because a service of
// its account is away. It tells the owner once, until beat says the rule runs again.
func (h *RuleHost) Suspend(id, hash string, cause error) bool {
	var se *script.ScriptError
	if !errors.Is(cause, script.ErrHostUnavailable) && !(errors.As(cause, &se) && se.Unavailable) &&
		(h.unavailable == nil || !h.unavailable()) {
		return false
	}
	now := h.clock()
	h.mu.Lock()
	h.lastOutage[id] = now
	told := h.st.Suspended[id] == hash
	if !told {
		if h.st.Suspended == nil {
			h.st.Suspended = map[string]string{}
		}
		h.st.Suspended[id] = hash
	}
	h.mu.Unlock()
	if !told {
		h.tellOutage(id, EventSuspended, cause)
	}
	return true
}

// resume releases the suspended rules once the outage is over.
func (h *RuleHost) resume(now int64) {
	h.mu.Lock()
	held := len(h.st.Suspended) > 0
	h.mu.Unlock()
	if !held || h.unavailable != nil && h.unavailable() {
		return
	}
	var back []string
	h.mu.Lock()
	for id := range h.st.Suspended {
		if now-h.lastOutage[id] >= resumeQuietMS {
			back = append(back, id)
			delete(h.st.Suspended, id)
			delete(h.lastOutage, id)
		}
	}
	h.mu.Unlock()
	for _, id := range back {
		h.tellOutage(id, EventResumed, nil)
	}
}

// tellOutage records and delivers one end of a suspension.
func (h *RuleHost) tellOutage(id, kind string, cause error) {
	if err := h.save(); err != nil {
		log.Error("script rules: save suspension fail", zap.String("rule", id), zap.Error(err))
	}
	spec, ok := h.runner.running(id)
	if !ok {
		return
	}
	level, text := "info", "the service is back: the rule runs again"
	detail := map[string]any{"exits_only": spec.ExitsOnly, "protects": protects(spec)}
	if cause != nil {
		level, text = "warn", SuspendedText
		if protects(spec) {
			level = "error"
		}
		detail["code"], detail["error"] = "host_unavailable", cause.Error()
	}
	h.runner.record(spec, Event{Kind: kind, Level: level, Message: text, Detail: detail})
	h.runner.deliver(Message{Account: spec.Act.Account, Script: spec.ID, Hash: spec.Hash, Version: spec.Meta.Version,
		Level: level, Text: text, TimeMS: h.clock()})
}
