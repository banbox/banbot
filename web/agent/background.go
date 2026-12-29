package agent

import (
	"context"
	"fmt"
	"time"

	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/agent/session"
	"github.com/banbox/banbot/web/mcp"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

const (
	retention   = 30 * 24 * time.Hour
	watchExpiry = 7 * 24 * time.Hour
	dailyPeriod = 24 * time.Hour
	// maxDaily bounds how many conversations of one owner run a daily check.
	maxDaily = 5
)

// Background supplies what runs started without a browser request need.
type Background struct {
	// Access resolves the current authorization of an owner; false when the login no longer has it. The turn
	// is restricted to read tools whatever it returns. Nil disables follow-ups and daily checks.
	Access func(account, user string) (Access, bool)
	// Task reads a persistent task; nil when the server has no tasks to wait for.
	Task func(context.Context, int64) (*ormu.Task, error)
}

// EnableSessions keeps conversations in dataDir/agent/sessions.sqlite. The database is created by the first
// conversation; the server's context closes it.
func (s *Server) EnableSessions(dataDir string, bg Background) {
	if dataDir == "" {
		return
	}
	ctx, cancel := context.WithCancel(s.parent)
	s.hub = &hub{ctx: ctx, cancel: cancel, dir: dataDir, bg: bg, runs: map[string]*liveRun{}}
	context.AfterFunc(s.parent, s.Close)
	if storeFile(dataDir) {
		s.openStore()
	}
}

// Close cancels the active runs, waits for them and closes the database.
func (s *Server) Close() {
	h := s.hub
	if h == nil {
		return
	}
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return
	}
	h.closed = true
	h.cancel()
	h.mu.Unlock()
	h.wg.Wait()
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.store != nil {
		_ = h.store.Close()
		h.store = nil
	}
}

// openStore returns the database, opening it on first use; nil when sessions are unavailable.
func (s *Server) openStore() *session.Store {
	h := s.hub
	if h == nil {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.store != nil || h.closed {
		return h.store
	}
	st, err := session.Open(h.dir)
	if err != nil {
		log.Warn("assistant conversations are not stored", zap.Error(err))
		return nil
	}
	h.store = st
	s.prune(st)
	if h.bg.Access != nil {
		h.wg.Add(1)
		goroutine.Detached("agent.Server.schedule", func() {
			defer h.wg.Done()
			s.schedule(st)
		})
		if h.bg.Task != nil {
			h.wg.Add(1)
			goroutine.Detached("agent.Server.followTasks", func() {
				defer h.wg.Done()
				tasks.SubscribeFinished(h.ctx, s.pollEvery, func(ctx context.Context) []int64 {
					return s.pendingTasks(ctx, st)
				}, h.bg.Task, func(done tasks.Finished) { s.taskFinished(st, done) })
			})
		}
	}
	return st
}

func (s *Server) prune(st *session.Store) {
	if err := st.Prune(s.hub.ctx, time.Now().Add(-retention).UnixMilli()); err != nil {
		log.Warn("prune assistant conversations", zap.Error(err))
	}
}

// schedule runs the daily checks that are due.
func (s *Server) schedule(st *session.Store) {
	tick := time.NewTicker(s.pollEvery)
	defer tick.Stop()
	pruned := time.Now()
	for {
		now := time.Now()
		due, err := st.DueDaily(s.hub.ctx, now.Add(-dailyPeriod).UnixMilli())
		if err != nil && s.hub.ctx.Err() == nil {
			log.Warn("list daily checks", zap.Error(err))
		}
		for _, sess := range due {
			claimed, err := st.ClaimDaily(s.hub.ctx, sess.ID, sess.LastDailyMS, now.UnixMilli())
			if err != nil || !claimed {
				continue
			}
			if !s.readOnlyTurn(st, sess, opening{kind: "daily",
				text: "Daily read-only check. Review the current state with read-only tools (recent tasks, results and, " +
					"where available, the account) and report anything that needs my attention, in the language of " +
					"my earlier messages."}) {
				_, _ = st.ClaimDaily(s.hub.ctx, sess.ID, now.UnixMilli(), sess.LastDailyMS)
			}
		}
		if now.Sub(pruned) > time.Hour {
			s.prune(st)
			pruned = now
		}
		select {
		case <-s.hub.ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// pendingTasks names the tasks conversations wait for and forgets watches that are too old.
func (s *Server) pendingTasks(ctx context.Context, st *session.Store) []int64 {
	watches, err := st.Watches(ctx)
	if err != nil {
		return nil
	}
	ids := make([]int64, 0, len(watches))
	for _, w := range watches {
		if time.Since(time.UnixMilli(w.CreatedMS)) > watchExpiry {
			_, _ = st.ClaimWatch(ctx, w.Session.ID, w.TaskID)
			continue
		}
		ids = append(ids, w.TaskID)
	}
	return ids
}

// taskFinished reports a finished task in the conversations that asked for it. A conversation with an active
// run or a busy model is tried again on the next poll.
func (s *Server) taskFinished(st *session.Store, done tasks.Finished) {
	watches, err := st.Watches(s.hub.ctx)
	if err != nil {
		return
	}
	for _, w := range watches {
		if w.TaskID != done.ID || s.activeRun(w.Session.ID) != nil {
			continue
		}
		claimed, err := st.ClaimWatch(s.hub.ctx, w.Session.ID, w.TaskID)
		if err != nil || !claimed || !w.Session.FollowTasks && !w.Follow {
			continue
		}
		if !s.readOnlyTurn(st, w.Session, opening{kind: "followup", taskID: done.ID, status: done.Stage,
			text: fmt.Sprintf("Task %d (%s), submitted in this conversation, finished with status %q. Check its status "+
				"and results with read-only tools and give the conclusion in the language of my earlier messages.",
				done.ID, done.Mode, done.Stage)}) {
			_ = st.AddWatch(s.hub.ctx, w.Session.ID, w.TaskID)
			if w.Follow {
				_ = st.FollowTask(s.hub.ctx, w.Session.ID, w.TaskID)
			}
		}
	}
}

// readOnlyTurn starts a turn nobody is waiting for. Its registry holds read tools only. It returns false when
// it should be retried; any other failure is recorded in the conversation.
func (s *Server) readOnlyTurn(st *session.Store, sess session.Session, q opening) bool {
	notice := func(code string) bool {
		s.note(st, sess, event{Type: "notice", Code: code, Kind: q.kind, TaskID: q.taskID, Status: q.status})
		return true
	}
	access, ok := s.hub.bg.Access(sess.Owner.Account, sess.Owner.User)
	if !ok || access.Registry == nil {
		return notice("access_disabled")
	}
	access.Registry = access.Registry.ReadOnly()
	access.Level = mcp.Read
	entry, code := s.pick(sess.Model)
	if code != "" {
		entry, code = s.pick("")
	}
	if code != "" {
		return notice(code)
	}
	if !entry.policy.covers(sess.Policy) {
		return notice("sharing_policy_changed")
	}
	switch _, _, code = s.start(access, sess, entry, q); code {
	case "busy":
		return false
	case "":
		return true
	}
	return notice(code)
}

// note appends an event outside a run.
func (s *Server) note(st *session.Store, sess session.Session, e event) {
	h := s.hub
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.runs[sess.ID] != nil {
		return
	}
	current, err := st.Get(h.ctx, sess.Owner, sess.ID)
	if err != nil {
		return
	}
	e.Seq = current.LastSeq + 1
	r := &liveRun{id: sess.ID, store: st, persist: context.WithoutCancel(h.ctx), seq: current.LastSeq, wake: make(chan struct{})}
	r.appendLocked(e)
}
