package common

import (
	"errors"

	"github.com/gofiber/fiber/v2"
)

// fiberToolError maps the *fiber.Error a core function returns to the tool error of its status;
// other errors pass through for the registry to classify.
func FiberToolError(err error) error {
	var fe *fiber.Error
	if errors.As(err, &fe) {
		te := StatusToolError(fe.Code, fe.Message)
		te.Status = fe.Code // REST keeps the status the core chose
		return te
	}
	return err
}
