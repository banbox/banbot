package agent

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banexg/log"
	"github.com/cloudwego/eino/schema"
	"go.uber.org/zap"

	"github.com/banbox/banbot/web/agent/session"
)

// Limits of a run that belongs to a stored conversation. Such a run does not depend on the request that
// started it: it ends by itself, on the cancel route or when the server stops. Once the connection that
// started it is gone, only read tools run.
const (
	sessionSteps   = 16
	sessionCalls   = 32
	sessionTimeout = 5 * time.Minute
	// textFlush and textDelay batch streamed text so the log stays small.
	textFlush = 256
	textDelay = 120 * time.Millisecond
	// maxHistory bounds the earlier messages sent to the model.
	maxHistory = 96 << 10
)

// hub holds the stored conversations of one server and their active runs.
type hub struct {
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu     sync.Mutex
	dir    string
	store  *session.Store
	bg     Background
	runs   map[string]*liveRun
	closed bool
}

// liveRun is the event log of an active run. Readers may join at any sequence number.
type liveRun struct {
	id     string
	base   int64 // last sequence number before the run
	store  *session.Store
	cancel context.CancelFunc
	// persist saves events also after the run was cancelled.
	persist context.Context

	// unattended is set once the client that started the run is gone and is never cleared.
	unattended atomic.Bool

	mu        sync.Mutex
	seq       int64
	events    []logged
	done      bool
	cancelled bool
	wake      chan struct{}
	text      strings.Builder
	timer     *time.Timer
}

type logged struct {
	seq  int64
	kind string
	data json.RawMessage
}

// publish numbers an event, keeps it for readers and saves it. Text is batched; UI commands are not saved.
func (r *liveRun) publish(e event) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.done {
		return nil
	}
	if e.Type == "text" {
		r.text.WriteString(e.Text)
		if r.text.Len() >= textFlush {
			r.flushLocked()
		} else if r.timer == nil {
			r.timer = time.AfterFunc(textDelay, func() {
				r.mu.Lock()
				defer r.mu.Unlock()
				if !r.done {
					r.flushLocked()
				}
			})
		}
		return nil
	}
	r.flushLocked()
	r.appendLocked(e)
	return nil
}

func (r *liveRun) flushLocked() {
	if r.timer != nil {
		r.timer.Stop()
		r.timer = nil
	}
	if r.text.Len() > 0 {
		e := event{Type: "text", Text: r.text.String()}
		r.text.Reset()
		r.appendLocked(e)
	}
}

func (r *liveRun) appendLocked(e event) {
	r.seq++
	e.Seq = r.seq
	saved := e
	e.Withheld = false // readers of the active run get the full result
	data, err := json.Marshal(e)
	if err != nil {
		return
	}
	r.events = append(r.events, logged{seq: e.Seq, kind: e.Type, data: data})
	if e.Type != "ui_cmd" {
		if saved.stored != nil {
			saved.Result = saved.stored
		}
		raw, err := json.Marshal(saved)
		if err == nil {
			err = r.store.Append(r.persist, r.id, saved.Seq, saved.Type, raw)
		}
		if err != nil {
			log.Warn("save assistant event", zap.String("type", saved.Type), zap.Error(err))
		}
	}
	close(r.wake)
	r.wake = make(chan struct{})
}

func (r *liveRun) finish() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.flushLocked()
	r.done = true
	close(r.wake)
	r.wake = make(chan struct{})
}

// since returns the events after seq, whether the run has ended, and a channel closed on the next change.
func (r *liveRun) since(seq int64) ([]logged, bool, <-chan struct{}) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []logged
	for _, e := range r.events {
		if e.seq > seq {
			out = append(out, e)
		}
	}
	return out, r.done, r.wake
}

func (r *liveRun) attended() bool { return !r.unattended.Load() }

// watchClient marks the run unattended when the client's connection closes. The response closes the
// connection, so no further request is read from it.
func (r *liveRun) watchClient(conn net.Conn) {
	goroutine.Detached("agent.liveRun.watchClient", func() {
		if conn.SetReadDeadline(time.Time{}) == nil {
			_, _ = io.Copy(io.Discard, conn)
		}
		r.unattended.Store(true)
	})
}

func (r *liveRun) stop() {
	r.mu.Lock()
	r.cancelled = true
	r.mu.Unlock()
	r.cancel()
}

// opening is what starts a run.
type opening struct {
	text, kind, status string
	taskID             int64
	page               PageContext
	ui                 *UICaps
}

func (s *Server) activeRun(id string) *liveRun {
	s.hub.mu.Lock()
	defer s.hub.mu.Unlock()
	return s.hub.runs[id]
}

// start appends the question to the conversation and runs the model in the background. code is "busy" or
// "unavailable" when no run started.
func (s *Server) start(access Access, sess session.Session, entry *modelEntry, q opening) (*liveRun, int64, string) {
	h := s.hub
	base := access.Context
	if base == nil {
		base = s.parent
	}
	h.mu.Lock()
	if h.closed || h.store == nil {
		h.mu.Unlock()
		return nil, 0, "unavailable"
	}
	st := h.store
	if h.runs[sess.ID] != nil {
		h.mu.Unlock()
		return nil, 0, "busy"
	}
	current, err := st.Get(h.ctx, sess.Owner, sess.ID)
	if err != nil {
		h.mu.Unlock()
		return nil, 0, "unavailable"
	}
	select {
	case entry.slots <- struct{}{}:
	default:
		h.mu.Unlock()
		return nil, 0, "busy"
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(base), s.sessionTimeout)
	unhook := context.AfterFunc(h.ctx, cancel)
	r := &liveRun{id: sess.ID, store: st, cancel: cancel, persist: context.WithoutCancel(base), base: current.LastSeq, seq: current.LastSeq, wake: make(chan struct{})}
	h.runs[sess.ID] = r
	h.wg.Add(1)
	h.mu.Unlock()

	release := func() {
		unhook()
		cancel()
		<-entry.slots
		r.finish()
		h.mu.Lock()
		delete(h.runs, sess.ID)
		h.mu.Unlock()
		h.wg.Done()
	}
	// Recorded also when the run is cancelled meanwhile, which then ends as cancelled.
	err = st.Touch(r.persist, sess.ID, entry.name, entry.policy.bits())
	if err == nil {
		_ = r.publish(event{Type: "user", Text: q.text, Kind: q.kind, TaskID: q.taskID, Status: q.status})
	}
	var history []*schema.Message
	var exempt []string
	if err == nil {
		var events []session.Event
		events, err = st.Events(r.persist, sess.Owner, sess.ID, 0)
		history, exempt = historyOf(events)
	}
	if err != nil {
		log.Warn("start assistant run", zap.Error(err))
		release()
		return nil, 0, "unavailable"
	}
	userSeq := r.base + 1
	goroutine.Detached("agent.Server.run", func() {
		defer release()
		err := s.runGuarded(ctx, entry, access, turn{history: history, exempt: exempt, context: q.page, ui: q.ui,
			policy: entry.policy, steps: s.sessionSteps, calls: s.sessionCalls, perCall: entry.timeout,
			submitted: s.submitted(r.persist, st, sess.ID), present: r.attended}, r.publish)
		r.mu.Lock()
		cancelled := r.cancelled
		r.mu.Unlock()
		_ = r.publish(finished(entry, cancelled, ctx.Err(), err))
	})
	return r, userSeq, ""
}

func (s *Server) submitted(ctx context.Context, st *session.Store, id string) func(int64) {
	if s.hub.bg.Task == nil {
		return nil
	}
	return func(taskID int64) {
		if err := st.AddWatch(ctx, id, taskID); err != nil {
			log.Warn("watch assistant task", zap.Error(err))
		}
	}
}

func (s *Server) runGuarded(ctx context.Context, entry *modelEntry, access Access, t turn, emit func(event) error) (err error) {
	defer func() {
		if recover() != nil {
			err = errors.New("agent panic")
		}
	}()
	chat, err := entry.factory()
	if err != nil {
		return &modelError{err}
	}
	return s.run(ctx, chat, access, t, emit)
}

// modelError is a failure of the model or its provider, as opposed to one of the run itself.
type modelError struct{ err error }

func (e *modelError) Error() string { return e.err.Error() }
func (e *modelError) Unwrap() error { return e.err }

// finished is the terminal event of a run; a failure is logged with what an operator needs to fix it.
func finished(entry *modelEntry, cancelled bool, ctxErr, err error) event {
	e := ending(cancelled, ctxErr, err)
	if e.Type != "error" || e.Code == "cancelled" || e.Code == "step_limit" || err == nil {
		return e
	}
	fields := []zap.Field{zap.String("model", entry.name), zap.String("reason", e.Code)}
	if status := probeHTTPStatus(err); status != 0 {
		fields = append(fields, zap.Int("status", status))
	}
	// A provider may quote the key back when it refuses it, so that reply stays out of the log.
	if e.Code != "authentication_failed" {
		fields = append(fields, zap.String("error", redact(err.Error(), entry.secret)))
	}
	log.Warn("assistant request failed", fields...)
	return e
}

var urlSecrets = regexp.MustCompile(`(https?://)[^/\s"@]+@|([?&][A-Za-z_-]*(?i:key|token|secret|auth)[A-Za-z_-]*=)[^&\s"]+`)

// redact removes the key and any credential in a URL from a log line.
func redact(text, secret string) string {
	if secret != "" {
		text = strings.ReplaceAll(text, secret, "***")
	}
	text = urlSecrets.ReplaceAllString(text, "${1}${2}***")
	return text[:utf8Cut(text, 500)]
}

// ending is the terminal event of a run.
func ending(cancelled bool, ctxErr, err error) event {
	switch {
	case cancelled:
		return event{Type: "error", Code: "cancelled"}
	case errors.Is(ctxErr, context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded):
		return event{Type: "error", Code: "timeout"}
	case errors.Is(err, errSteps):
		return event{Type: "error", Code: "step_limit"}
	case errors.As(err, new(*modelError)):
		return event{Type: "error", Code: probeReason(err)}
	case err != nil:
		return event{Type: "error", Code: "chat_failed"}
	}
	return event{Type: "done"}
}

// historyOf rebuilds the user and assistant messages of a saved conversation. Tool results are not replayed,
// as for a browser that sends its own history.
func historyOf(events []session.Event) (history []*schema.Message, exempt []string) {
	var reply strings.Builder
	add := func(role schema.RoleType, text string) {
		if text = strings.TrimSpace(text); text != "" {
			history = append(history, &schema.Message{Role: role, Content: text[:utf8Cut(text, maxContent)]})
		}
	}
	flush := func() {
		add(schema.Assistant, reply.String())
		reply.Reset()
	}
	for _, saved := range events {
		var e event
		if json.Unmarshal(saved.Data, &e) != nil {
			continue
		}
		if saved.Type == "text" {
			reply.WriteString(e.Text)
			continue
		}
		flush()
		if saved.Type == "user" {
			add(schema.User, e.Text)
			exempt = append(exempt, e.Text)
		}
	}
	flush()
	history = history[max(0, len(history)-maxMessages):]
	size := 0
	for _, m := range history {
		size += len(m.Content)
	}
	for len(history) > 1 && size > maxHistory {
		size -= len(history[0].Content)
		history = history[1:]
	}
	return history, exempt
}

// storeFile reports whether a database already exists, so an unused server creates no files.
func storeFile(dir string) bool {
	_, err := os.Stat(session.Path(dir))
	return err == nil
}
