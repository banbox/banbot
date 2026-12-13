package op

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gofiber/fiber/v2"
)

type fileIn struct {
	Name string `json:"name" query:"name" validate:"required"`
}

func replyOp(level Level) Op {
	return Operation[struct{}, fileIn, Reply]{
		Meta: Meta{Name: "get_file", Path: "/file", Level: level, NoMCP: true},
		Handle: func(_ context.Context, _ struct{}, in fileIn) (Reply, error) {
			return Stream{ContentType: "text/plain", Filename: in.Name, NoStore: true, Body: strings.NewReader("payload")}, nil
		},
	}.Bind(struct{}{})
}

// A streaming route gets the adapter's checks before anything is written: input validation and the
// permission level apply exactly as they do to a JSON route.
func TestReplyRoutesAreCheckedByTheAdapter(t *testing.T) {
	for _, tc := range []struct {
		name  string
		level Level
		url   string
		want  int
		body  string
	}{
		{"streams", Read, "/file?name=a.txt", http.StatusOK, "payload"},
		{"invalid input", Read, "/file", http.StatusBadRequest, ""},
		{"level too low", Edit, "/file?name=a.txt", http.StatusForbidden, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			app := fiber.New()
			Fiber(app, FiberOptions{Principal: func(*fiber.Ctx) (Principal, error) { return Principal{Level: Read}, nil }}, replyOp(tc.level))
			rsp, err := app.Test(httptest.NewRequest(http.MethodGet, tc.url, nil), -1)
			if err != nil {
				t.Fatal(err)
			}
			defer rsp.Body.Close()
			raw, _ := io.ReadAll(rsp.Body)
			if rsp.StatusCode != tc.want {
				t.Fatalf("status = %d, want %d (%s)", rsp.StatusCode, tc.want, raw)
			}
			if tc.want == http.StatusOK {
				if string(raw) != tc.body || rsp.Header.Get("Cache-Control") != "no-store" ||
					!strings.Contains(rsp.Header.Get("Content-Disposition"), "a.txt") {
					t.Fatalf("body %q headers %v", raw, rsp.Header)
				}
			} else if strings.Contains(string(raw), "payload") {
				t.Fatalf("refused request leaked the payload: %s", raw)
			}
		})
	}
}

// Mounting an operation above Read without a Principal resolver fails at startup instead of granting the
// level to every caller.
func TestFiberRefusesWriteOperationWithoutPrincipal(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("mount without a Principal resolver did not panic")
		}
	}()
	Fiber(fiber.New(), FiberOptions{}, replyOp(Edit))
}

func TestFiberServesReadOperationWithoutPrincipal(t *testing.T) {
	app := fiber.New()
	Fiber(app, FiberOptions{}, replyOp(Read))
	rsp, err := app.Test(httptest.NewRequest(http.MethodGet, "/file?name=a.txt", nil), -1)
	if err != nil || rsp.StatusCode != http.StatusOK {
		t.Fatalf("status %v err %v", rsp, err)
	}
	rsp.Body.Close()
}
