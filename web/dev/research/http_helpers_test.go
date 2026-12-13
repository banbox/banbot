package research

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http/httptest"
	"testing"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/base"
	"github.com/gofiber/fiber/v2"
)

func newWebApp() *fiber.App                { return base.NewApp() }
func webBasicAuth(pw string) fiber.Handler { return base.BasicAuth(pw) }

// btExtAddTask inserts a backtest task row.
func btExtAddTask(t *testing.T, server *Handlers, params ormu.AddTaskParams) *ormu.Task {
	t.Helper()
	qu, conn, err := server.Conn()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	params.Mode = "backtest"
	task, addErr := qu.AddTask(context.Background(), params)
	if addErr != nil {
		t.Fatal(addErr)
	}
	return task
}

// btExtRequest calls a dev route through the domain routes of regAPI and decodes the JSON response.
func btExtRequest(t *testing.T, s *Handlers, method, path string, body any, status int, out any) {
	t.Helper()
	app := newWebApp()
	regAPI(s, app.Group("/api/dev"))
	var raw []byte
	if body != nil {
		var err error
		raw, err = json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
	}
	req := httptest.NewRequest(method, "/api/dev/"+path, bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	rsp, err := app.Test(req, -1)
	if err != nil {
		t.Fatal(err)
	}
	defer rsp.Body.Close()
	if rsp.StatusCode != status {
		var errorBody bytes.Buffer
		_, _ = errorBody.ReadFrom(rsp.Body)
		t.Fatalf("%s %s returned %d, want %d: %s", method, path, rsp.StatusCode, status, errorBody.String())
	}
	if out != nil {
		if err := json.NewDecoder(rsp.Body).Decode(out); err != nil {
			t.Fatal(err)
		}
	}
}
