package agent

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/banbox/banbot/web/agent/session"
	"github.com/cloudwego/eino/schema"
	"github.com/gofiber/fiber/v2"
)

const maxTitle = 60

func ownerOf(access Access) session.Owner {
	return session.Owner{Account: access.Account, User: access.User}
}

func sseHeaders(c *fiber.Ctx) {
	c.Set(fiber.HeaderContentType, "text/event-stream")
	c.Set(fiber.HeaderCacheControl, "no-cache, no-transform")
	c.Set("X-Accel-Buffering", "no")
}

// reply streams one event that explains why nothing ran.
func reply(c *fiber.Ctx, e event) error {
	sseHeaders(c)
	c.Context().SetBodyStreamWriter(func(w *bufio.Writer) { _ = writeEvent(w, e) })
	return nil
}

func writeFrame(w *bufio.Writer, kind string, seq int64, data []byte) error {
	if seq > 0 {
		if _, err := fmt.Fprintf(w, "id: %d\n", seq); err != nil {
			return err
		}
	}
	if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", kind, data); err != nil {
		return err
	}
	return w.Flush()
}

func writeEvent(w *bufio.Writer, e event) error {
	data, err := json.Marshal(e)
	if err != nil {
		return err
	}
	return writeFrame(w, e.Type, e.Seq, data)
}

// follow sends every event of a conversation after seq, then follows its active run. It ends with "idle";
// leaving does not stop the run.
func (s *Server) follow(w *bufio.Writer, owner session.Owner, id string, seq int64) {
	st := s.openStore()
	if st == nil {
		return
	}
	// saved sends the stored events in (seq, upto]; upto 0 means all.
	saved := func(upto int64) error {
		events, err := st.Events(s.hub.ctx, owner, id, seq)
		if err != nil {
			return err
		}
		for _, e := range events {
			if upto > 0 && e.Seq > upto {
				break
			}
			if err := writeFrame(w, e.Type, e.Seq, e.Data); err != nil {
				return err
			}
			seq = e.Seq
		}
		return nil
	}
	if _, err := w.WriteString(": connected\n\n"); err != nil || w.Flush() != nil {
		return
	}
	idle := func() { _ = writeFrame(w, "idle", 0, []byte(fmt.Sprintf(`{"seq":%d}`, seq))) }
	r := s.activeRun(id)
	if r == nil {
		if saved(0) == nil {
			idle()
		}
		return
	}
	if seq < r.base {
		if saved(r.base) != nil {
			return
		}
		seq = max(seq, r.base)
	}
	tick := time.NewTicker(2 * time.Second)
	defer tick.Stop()
	for {
		events, done, wake := r.since(seq)
		for _, e := range events {
			if writeFrame(w, e.kind, e.seq, e.data) != nil {
				return
			}
			seq = e.seq
		}
		if done {
			idle()
			return
		}
		select {
		case <-wake:
		case <-s.hub.ctx.Done():
			return
		case <-tick.C:
			if _, err := w.WriteString(": heartbeat\n\n"); err != nil || w.Flush() != nil {
				return
			}
		}
	}
}

// chatSession starts a background run for a stored conversation and streams it.
func (s *Server) chatSession(c *fiber.Ctx, access Access, req ChatRequest) error {
	if !req.validSession() || req.SessionID != "" && req.NewSession {
		return fiber.NewError(fiber.StatusBadRequest, "invalid_messages")
	}
	if access.Registry == nil {
		return reply(c, event{Type: "status", Code: "access_disabled"})
	}
	entry, code := s.pick(req.Model)
	if code != "" {
		return reply(c, event{Type: "status", Code: code})
	}
	if !echoes(req, entry.policy) {
		return fiber.NewError(fiber.StatusConflict, "sharing_policy_changed")
	}
	st := s.openStore()
	if st == nil {
		return reply(c, event{Type: "error", Code: "sessions_unavailable"})
	}
	owner, ctx := ownerOf(access), s.hub.ctx
	text := req.Messages[0].Content
	var sess session.Session
	var err error
	if req.NewSession {
		sess, err = st.Create(ctx, owner, title(text), entry.name)
	} else {
		sess, err = st.Get(ctx, owner, req.SessionID)
	}
	if err != nil {
		return sessionError(err)
	}
	if !entry.policy.covers(sess.Policy) {
		return fiber.NewError(fiber.StatusConflict, "sharing_policy_changed")
	}
	if err := s.settings(st, owner, sess, req.FollowTasks, req.DailyCheck); err != nil {
		if req.NewSession {
			_ = st.Delete(ctx, owner, sess.ID)
		}
		return err
	}
	r, seq, code := s.start(access, sess, entry, opening{text: text, page: req.Context, ui: req.UI})
	if code != "" {
		if req.NewSession {
			_ = st.Delete(ctx, owner, sess.ID)
		}
		return reply(c, event{Type: "error", Code: code})
	}
	sseHeaders(c)
	c.Context().SetConnectionClose()
	r.watchClient(c.Context().Conn())
	c.Context().SetBodyStreamWriter(func(w *bufio.Writer) {
		// A failed write ends the stream too, so this covers what the connection watch misses.
		defer r.unattended.Store(true)
		if writeEvent(w, event{Type: "session", SessionID: sess.ID, Seq: seq}) != nil {
			return
		}
		s.follow(w, owner, sess.ID, seq)
	})
	return nil
}

// echoes rejects a request made under a sharing policy other than the current one.
func echoes(req ChatRequest, p policy) bool {
	return (req.ShareTradingData == nil || *req.ShareTradingData == p.trading) &&
		(req.ShareStrategySource == nil || *req.ShareStrategySource == p.source)
}

func title(text string) string {
	text = strings.Join(strings.Fields(text), " ")
	if utf8.RuneCountInString(text) > maxTitle {
		text = string([]rune(text)[:maxTitle]) + "…"
	}
	return text
}

func sessionError(err error) error {
	if errors.Is(err, session.ErrNotFound) {
		return fiber.NewError(fiber.StatusNotFound, "session_not_found")
	}
	return fiber.ErrInternalServerError
}

func (s *Server) settings(st *session.Store, owner session.Owner, sess session.Session, followTasks, daily *bool) error {
	if followTasks == nil && daily == nil {
		return nil
	}
	if daily != nil && *daily && !sess.DailyCheck {
		n, err := st.CountDaily(s.hub.ctx, owner)
		if err != nil {
			return fiber.ErrInternalServerError
		}
		if n >= maxDaily {
			return fiber.NewError(fiber.StatusConflict, "daily_limit")
		}
	}
	if err := st.Settings(s.hub.ctx, owner, sess.ID, followTasks, daily); err != nil {
		return sessionError(err)
	}
	return nil
}

type sessionView struct {
	session.Session
	Tasks         []session.PendingTask `json:"tasks,omitempty"`
	Running       bool                  `json:"running"`
	SharedTrading bool                  `json:"shared_trading_data"`
	SharedSource  bool                  `json:"shared_strategy_source"`
}

// Sessions lists the owner's conversations.
func (s *Server) Sessions(c *fiber.Ctx, access Access) error {
	c.Set(fiber.HeaderCacheControl, "no-store")
	list := []sessionView{}
	if s.hub == nil {
		return c.JSON(fiber.Map{"available": false, "sessions": list})
	}
	// Listing does not create the database.
	if storeFile(s.hub.dir) {
		st := s.openStore()
		if st == nil {
			return c.JSON(fiber.Map{"available": false, "sessions": list})
		}
		rows, err := st.List(s.hub.ctx, ownerOf(access))
		if err != nil {
			return fiber.ErrInternalServerError
		}
		for _, row := range rows {
			var pending []session.PendingTask
			if row.PendingTasks > 0 {
				if pending, err = st.Pending(s.hub.ctx, row.ID); err != nil {
					return fiber.ErrInternalServerError
				}
			}
			list = append(list, sessionView{Session: row, Tasks: pending, Running: s.activeRun(row.ID) != nil,
				SharedTrading: row.Policy&policyTrading != 0, SharedSource: row.Policy&policySource != 0})
		}
	}
	return c.JSON(fiber.Map{"available": true, "sessions": list, "retention_days": int(retention / (24 * time.Hour)),
		"daily_check": s.hub.bg.Access != nil, "follow_tasks": s.hub.bg.Task != nil && s.hub.bg.Access != nil})
}

// owned loads a conversation of the request's owner.
func (s *Server) owned(access Access, id string) (*session.Store, session.Session, error) {
	st := s.openStore()
	if st == nil || len(id) != 32 {
		return nil, session.Session{}, fiber.NewError(fiber.StatusNotFound, "session_not_found")
	}
	sess, err := st.Get(s.hub.ctx, ownerOf(access), id)
	if err != nil {
		return nil, session.Session{}, sessionError(err)
	}
	return st, sess, nil
}

// Events replays a conversation from after and follows its active run.
func (s *Server) Events(c *fiber.Ctx, access Access) error {
	after, err := strconv.ParseInt(c.Query("after", "0"), 10, 64)
	if err != nil || after < 0 {
		return fiber.NewError(fiber.StatusBadRequest, "invalid_after")
	}
	_, sess, err := s.owned(access, strings.Clone(c.Query("session_id")))
	if err != nil {
		return err
	}
	owner := ownerOf(access)
	sseHeaders(c)
	c.Context().SetBodyStreamWriter(func(w *bufio.Writer) { s.follow(w, owner, sess.ID, after) })
	return nil
}

type sessionRequest struct {
	SessionID   string `json:"session_id"`
	FollowTasks *bool  `json:"follow_tasks,omitempty"`
	DailyCheck  *bool  `json:"daily_check,omitempty"`
	// FollowTaskID asks for the follow-up of one pending task only.
	FollowTaskID int64 `json:"follow_task_id,omitempty"`
}

func (s *Server) sessionPost(c *fiber.Ctx, access Access, act func(*session.Store, session.Session, sessionRequest) error) error {
	var req sessionRequest
	if err := decode(c, &req, 4<<10); err != nil {
		return err
	}
	st, sess, err := s.owned(access, req.SessionID)
	if err != nil {
		return err
	}
	if err := act(st, sess, req); err != nil {
		return err
	}
	return c.JSON(fiber.Map{"ok": true})
}

// UpdateSession changes the follow-up switches of a conversation.
func (s *Server) UpdateSession(c *fiber.Ctx, access Access) error {
	return s.sessionPost(c, access, func(st *session.Store, sess session.Session, req sessionRequest) error {
		if req.FollowTaskID != 0 {
			if err := st.FollowTask(s.hub.ctx, sess.ID, req.FollowTaskID); err != nil {
				return sessionError(err)
			}
		}
		return s.settings(st, ownerOf(access), sess, req.FollowTasks, req.DailyCheck)
	})
}

// DeleteSession removes a conversation and stops its run.
func (s *Server) DeleteSession(c *fiber.Ctx, access Access) error {
	return s.sessionPost(c, access, func(st *session.Store, sess session.Session, _ sessionRequest) error {
		if r := s.activeRun(sess.ID); r != nil {
			r.stop()
		}
		if err := st.Delete(s.hub.ctx, ownerOf(access), sess.ID); err != nil {
			return sessionError(err)
		}
		return nil
	})
}

// Cancel stops the active run of a conversation.
func (s *Server) Cancel(c *fiber.Ctx, access Access) error {
	return s.sessionPost(c, access, func(_ *session.Store, sess session.Session, _ sessionRequest) error {
		if r := s.activeRun(sess.ID); r != nil {
			r.stop()
		}
		return nil
	})
}

// validSession bounds the single question of a stored conversation.
func (r ChatRequest) validSession() bool {
	return len(r.Messages) == 1 && r.Messages[0].Role == schema.User && r.valid() && len(r.SessionID) <= 32
}
