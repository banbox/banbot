package orders

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/banbox/banbot/web/op"
)

// The reply that names a statement carries its link: a paired key reads only the downloads it started.
func TestStatementDownloadBelongsToItsStarter(t *testing.T) {
	as := func(user, keyID string) context.Context {
		return context.WithValue(context.Background(), op.PrincipalKey{}, op.Principal{User: user, KeyID: keyID})
	}
	h := &Orders{}
	mine, theirs, person := as("agent:tk_1", "tk_1"), as("agent:tk_2", "tk_2"), as("trader", "")
	h.noteDownload(mine, "trades", json.RawMessage(`{"avg":1,"downloadId":"d1"}`))
	h.noteDownload(person, "trades", json.RawMessage(`{"data":{"id":9007199254740993}}`))
	if err := h.ownDownload(mine, "trades", "d1"); err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]struct {
		ctx        context.Context
		source, id string
	}{
		"another key": {theirs, "trades", "d1"}, "a person's": {mine, "trades", "9007199254740993"},
		"another source": {mine, "income", "d1"}, "unknown": {mine, "trades", "d2"},
	} {
		if h.ownDownload(c.ctx, c.source, c.id) == nil {
			t.Fatalf("%s was readable", name)
		}
	}
	if err := h.ownDownload(person, "trades", "d1"); err != nil {
		t.Fatal(err)
	}
}
