package op

import (
	"bytes"
	"encoding/json"
	"io"
	"mime"
	"net/http"
	"strings"

	"github.com/banbox/banbot/web/mcp"
	"github.com/gofiber/fiber/v2"
)

// FiberOptions configures the routes Fiber registers.
type FiberOptions struct {
	// Principal resolves the caller of a request, after the route's own
	// authentication middleware ran. It may be nil only for Read operations: mounting an
	// operation that needs a higher level without a resolver panics at startup, so a
	// forgotten Principal can never grant a write.
	Principal func(c *fiber.Ctx) (Principal, error)
	// Before runs ahead of the adapter for every route (same-origin and similar guards).
	Before []fiber.Handler
}

// Fiber mounts every operation that has a Path on router. Each request is
// decoded (query for GET and DELETE, JSON body otherwise), validated, checked
// against the principal's level and handed to the operation. Errors are returned
// as the shared JSON envelope themselves, so routes mounted into an embedding app answer the same
// way whatever ErrorHandler that app uses.
func Fiber(router fiber.Router, opts FiberOptions, ops ...Op) {
	for _, o := range ops {
		meta := o.Meta()
		if meta.Path == "" {
			continue
		}
		if opts.Principal == nil && meta.Level > Read {
			panic("op.Fiber: operation " + meta.Name + " needs a Principal resolver for its permission level")
		}
		handlers := append(append([]fiber.Handler(nil), opts.Before...), fiberHandler(o, opts))
		router.Add(meta.Method, meta.Path, handlers...)
	}
}

func fiberHandler(o Op, opts FiberOptions) fiber.Handler {
	meta := o.Meta()
	return func(c *fiber.Ctx) error {
		if meta.NoStore {
			// replies that carry secrets must not be cached, failures included
			c.Set(fiber.HeaderCacheControl, "no-store")
		}
		p := Principal{Level: Read}
		if opts.Principal != nil {
			var err error
			if p, err = opts.Principal(c); err != nil {
				return ErrHandler(c, err)
			}
		}
		if p.Level < meta.Level {
			return ErrHandler(c, &APIError{Code: mcp.CodeForbidden, Stage: "authorization", Field: "level", Reason: "operation needs a higher permission level"})
		}
		if p.IdempotencyKey == "" {
			p.IdempotencyKey = strings.Clone(c.Get("Idempotency-Key"))
		}
		ctx := WithPrincipal(c.UserContext(), p)
		out, err := o.Call(ctx, func(dst any) error { return decodeFiber(c, meta, dst) })
		if err != nil {
			return ErrHandler(c, err)
		}
		if reply, ok := out.(Reply); ok {
			return reply.Send(c)
		}
		return c.JSON(out)
	}
}

// PlainBody refuses a compressed request body. fiber unpacks one without a limit as soon as it is read, so its size says
// nothing about the memory it takes. Mounted ahead of all routes it covers every reader of a body.
func PlainBody(c *fiber.Ctx) error {
	if _, err := RequestBody(c); err != nil {
		return ErrHandler(c, err)
	}
	return c.Next()
}

// RequestBody is the body of a request as it was sent; a compressed one is refused.
func RequestBody(c *fiber.Ctx) ([]byte, error) {
	if encoding := strings.TrimSpace(c.Get(fiber.HeaderContentEncoding)); encoding != "" && !strings.EqualFold(encoding, "identity") {
		return nil, &APIError{Code: mcp.CodeInvalidArgument, Stage: "validation", Field: "content_encoding", Reason: "send the request body uncompressed",
			Status: fiber.StatusUnsupportedMediaType}
	}
	return c.BodyRaw(), nil
}

func decodeFiber(c *fiber.Ctx, meta Meta, dst any) error {
	if meta.Method == http.MethodGet || meta.Method == http.MethodDelete {
		if len(c.Context().QueryArgs().QueryString()) > 0 {
			if err := c.QueryParser(dst); err != nil {
				return Invalid("query", err.Error())
			}
			// the parser stores strings of the request buffer
			CloneStrings(dst)
		}
		return nil
	}
	// Writes take their input from the JSON body only; a query string would be a second, unvalidated channel.
	if len(c.Context().QueryArgs().QueryString()) > 0 {
		return Invalid("query", "query parameters are not accepted; send a JSON body")
	}
	body, err := RequestBody(c)
	if err != nil {
		return err
	}
	if meta.MaxBody > 0 && len(body) > meta.MaxBody {
		return &APIError{Code: mcp.CodeInvalidArgument, Stage: "validation", Field: "body", Reason: "request body is too large",
			Status: fiber.StatusRequestEntityTooLarge}
	}
	if len(body) > 0 {
		// A browser form or fetch always names its content type, so only a declared non-JSON type is refused.
		if ct := c.Get(fiber.HeaderContentType); ct != "" {
			if mediaType, _, _ := mime.ParseMediaType(ct); mediaType != fiber.MIMEApplicationJSON {
				return &APIError{Code: mcp.CodeInvalidArgument, Stage: "validation", Field: "content_type", Reason: "application/json required",
					Status: fiber.StatusUnsupportedMediaType}
			}
		}
	}
	return decodeJSON(bytes.NewReader(body), dst)
}

// decodeJSON strictly decodes one JSON object; both the HTTP body and MCP
// arguments take this path, so malformed input reads the same on every entry.
func decodeJSON(r io.Reader, dst any) error {
	raw, err := io.ReadAll(r)
	if err != nil {
		return Invalid("arguments", "request body is unreadable")
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return Invalid("arguments", cleanJSONError(err))
	}
	if dec.More() {
		return Invalid("arguments", "expected a single JSON object")
	}
	return nil
}

func cleanJSONError(err error) string {
	text := err.Error()
	if rest, ok := strings.CutPrefix(text, "json: "); ok {
		text = rest
	}
	return text
}
