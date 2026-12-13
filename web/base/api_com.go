package base

import (
	"errors"
	"fmt"
	"strings"

	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/go-playground/validator/v10"
	"github.com/gofiber/fiber/v2"
)

// val validates request structs; the validator caches struct metadata and is safe for concurrent use.
var val = validator.New(validator.WithRequiredStructEnabled())

type (
	BadField struct {
		Field string
		Tag   string
		Value interface{}
	}

	BadFields struct {
		Items []*BadField
	}
)

func Validate(data interface{}) *BadFields {
	errArr := val.Struct(data)
	if errArr != nil {
		var ive *validator.InvalidValidationError
		if errors.As(errArr, &ive) {
			return &BadFields{
				Items: []*BadField{
					{
						Field: "invalid",
						Tag:   "invalid",
						Value: ive.Error(),
					},
				},
			}
		}
		var fields []*BadField
		for _, err := range errArr.(validator.ValidationErrors) {
			var elem BadField
			elem.Field = err.Field()
			elem.Tag = err.Tag()
			elem.Value = err.Value()
			fields = append(fields, &elem)
		}
		return &BadFields{Items: fields}
	}
	return nil
}

func (f *BadFields) Error() string {
	if f == nil {
		return ""
	}
	texts := make([]string, 0, len(f.Items))
	for _, it := range f.Items {
		texts = append(texts, fmt.Sprintf("[%s]: '%v', must %s", it.Field, it.Value, it.Tag))
	}
	return strings.Join(texts, ", ")
}

// ErrHandler renders every error as the shared JSON envelope {"error":{code,field,message}}.
func ErrHandler(c *fiber.Ctx, err error) error {
	var fieldErr *BadFields
	if errors.As(err, &fieldErr) && fieldErr != nil && len(fieldErr.Items) > 0 {
		err = &op.APIError{Code: mcp.CodeInvalidArgument, Stage: "validation", Field: fieldErr.Items[0].Field, Reason: fieldErr.Error()}
	}
	return op.ErrHandler(c, err)
}
