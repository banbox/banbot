package base

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gofiber/fiber/v2"
)

// An app that embeds the routes may read the client address from a header, which lives in a pooled buffer.
func TestOwnerPrincipalCopiesTheAddress(t *testing.T) {
	app := fiber.New(fiber.Config{ProxyHeader: "X-Real-IP"})
	var got string
	app.Get("/", func(c *fiber.Ctx) error {
		p, err := OwnerPrincipal(c)
		got = p.IP
		c.Request().Header.Set("X-Real-IP", "999.999.9.9")
		return err
	})
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("X-Real-IP", "192.168.1.1")
	res, err := app.Test(req, -1)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if got != "192.168.1.1" {
		t.Fatalf("address %q", got)
	}
}
