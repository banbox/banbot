package agent

import (
	"context"
	"errors"
	"time"

	"github.com/banbox/banbot/web/agent/session"
	"github.com/cloudwego/eino/components/model"
)

// Hooks for tests of package agent_test.
func UseModel(s *Server, chat model.ToolCallingChatModel, poll time.Duration, calls int) {
	s.factory = func() (model.ToolCallingChatModel, error) { return chat, nil }
	s.pollEvery, s.sessionCalls, s.sessionSteps = poll, calls, 4
}

// WatchForTask creates a conversation that follows tasks and waits for taskID.
func WatchForTask(ctx context.Context, s *Server, taskID int64) (string, error) {
	st := s.openStore()
	sess, err := st.Create(ctx, session.Owner{}, "test", "")
	if err != nil {
		return "", err
	}
	on := true
	if err := st.Settings(ctx, sess.Owner, sess.ID, &on, nil); err != nil {
		return "", err
	}
	return sess.ID, st.AddWatch(ctx, sess.ID, taskID)
}

// SavedEvents returns the saved log of a conversation of the single development owner.
func SavedEvents(ctx context.Context, s *Server, id string) ([]session.Event, error) {
	return s.openStore().Events(ctx, session.Owner{}, id, 0)
}

// StartRun starts a run a user asked for, as the chat route does. detach is what losing the client does.
func StartRun(ctx context.Context, s *Server, access Access) (id string, detach func(), err error) {
	st := s.openStore()
	sess, err := st.Create(ctx, ownerOf(access), "test", "")
	if err != nil {
		return "", nil, err
	}
	entry, code := s.pick("")
	if code != "" {
		return "", nil, errors.New(code)
	}
	r, _, code := s.start(access, sess, entry, opening{text: "go"})
	if code != "" {
		return "", nil, errors.New(code)
	}
	return sess.ID, func() { r.unattended.Store(true) }, nil
}
