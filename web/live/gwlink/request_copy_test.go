package gwlink

import (
	"crypto/sha256"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/banbox/banbot/web/mcp/gateway"
	"github.com/gofiber/fiber/v2"
)

// The subject becomes the principal of the read, so it must not point into the request buffer.
func TestGatewaySubjectIsCopied(t *testing.T) {
	reader := &gatewayReader{expected: sha256.Sum256([]byte("secret")), subjects: map[string]bool{"gw": true}, boundAccount: "acc"}
	app := fiber.New()
	var got string
	app.Get("/", func(c *fiber.Ctx) error {
		subject, ok, err := reader.authenticate(c)
		if !ok {
			t.Error("not authenticated", err)
		}
		got = subject
		c.Request().Header.Set(gateway.SubjectHeader, "zz")
		return nil
	})
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set(fiber.HeaderAuthorization, "Bearer secret")
	req.Header.Set(gateway.SubjectHeader, "gw")
	req.Header.Set(gateway.AccountHeader, "acc")
	res, err := app.Test(req, -1)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if got != "gw" {
		t.Fatalf("subject %q", got)
	}
}
