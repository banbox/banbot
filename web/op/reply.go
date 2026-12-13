package op

import (
	"io"
	"mime"

	"github.com/gofiber/fiber/v2"
)

// Reply is an output that writes its own HTTP response instead of being encoded as JSON: file downloads and
// report pages. The adapter has already decoded and validated the input and enforced the permission level
// when it calls Send, so a streaming route gets the same default-deny checks as a JSON one. A Reply is
// meaningful on REST only; operations returning one set Meta.NoMCP.
type Reply interface {
	Send(c *fiber.Ctx) error
}

// Stream is a Reply that sends Body (closed afterwards by fiber when it is an io.Closer) with the given
// media type. Filename adds an attachment disposition; Size is the body length when known (-1 otherwise).
type Stream struct {
	ContentType string    `json:"-"`
	Filename    string    `json:"-"`
	Size        int       `json:"-"`
	NoSniff     bool      `json:"-"`
	NoStore     bool      `json:"-"`
	Body        io.Reader `json:"-"`
}

// Send writes the stream.
func (s Stream) Send(c *fiber.Ctx) error {
	if s.NoStore {
		c.Set(fiber.HeaderCacheControl, "no-store")
	}
	if s.Filename != "" {
		c.Set(fiber.HeaderContentDisposition, mime.FormatMediaType("attachment", map[string]string{"filename": s.Filename}))
	}
	if s.NoSniff {
		c.Set("X-Content-Type-Options", "nosniff")
	}
	c.Set(fiber.HeaderContentType, s.ContentType)
	if s.Size > 0 {
		return c.SendStream(s.Body, s.Size)
	}
	return c.SendStream(s.Body)
}

// Document is a Reply that sends an in-memory body, such as a merged report page.
type Document struct {
	ContentType string `json:"-"`
	Body        []byte `json:"-"`
}

// Send writes the document.
func (p Document) Send(c *fiber.Ctx) error {
	c.Set(fiber.HeaderContentType, p.ContentType)
	return c.Send(p.Body)
}
