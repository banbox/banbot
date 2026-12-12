package op

import (
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"strings"

	"github.com/banbox/banbot/web/mcp"
	utils2 "github.com/banbox/banexg/utils"
	"github.com/go-playground/validator/v10"
)

var timeframeText = regexp.MustCompile(`^[1-9]\d{0,3}[smhdw]$`)
var symbolText = regexp.MustCompile(`^[A-Za-z0-9:/_.\-]{1,100}$`)

// Validator is implemented by inputs with cross-field rules the tags cannot
// express. It runs after the tag validation of every entry point.
type Validator interface{ Validate() error }

// fieldName is the wire name reported for a failing struct field: the json name,
// then the query name, then the Go name.
func fieldName(f reflect.StructField) string {
	for _, key := range []string{"json", "query"} {
		name, _, _ := strings.Cut(f.Tag.Get(key), ",")
		if name == "-" {
			continue
		}
		if name != "" {
			return name
		}
	}
	return f.Name
}

func newValidator() *validator.Validate {
	v := validator.New(validator.WithRequiredStructEnabled())
	v.RegisterTagNameFunc(fieldName)
	// tf: a timeframe such as 1m, 1h or 1d that the exchange layer can convert.
	_ = v.RegisterValidation("tf", func(fl validator.FieldLevel) bool {
		text := fl.Field().String()
		if text == "" {
			return true
		}
		if !timeframeText.MatchString(text) {
			return false
		}
		secs, err := utils2.TFToSecSafe(text)
		return err == nil && secs > 0
	})
	// symbol: a symbol such as BTC/USDT:USDT.
	_ = v.RegisterValidation("symbol", func(fl validator.FieldLevel) bool {
		text := fl.Field().String()
		return text == "" || symbolText.MatchString(text)
	})
	return v
}

// validationError converts a validator failure to the shared API error. The
// first failing field names the error and every failure is listed in the message.
func validationError(err error) *APIError {
	var verrs validator.ValidationErrors
	if !errors.As(err, &verrs) {
		return &APIError{Code: mcp.CodeInvalidArgument, Stage: "validation", Field: "arguments", Reason: err.Error()}
	}
	failure := &APIError{Code: mcp.CodeInvalidArgument, Stage: "validation"}
	texts := make([]string, 0, len(verrs))
	for _, e := range verrs {
		_, name, _ := strings.Cut(e.Namespace(), ".")
		if name == "" {
			name = e.Field()
		}
		if failure.Field == "" {
			failure.Field = name
		}
		rule := e.Tag()
		if e.Param() != "" {
			rule += "=" + e.Param()
		}
		texts = append(texts, fmt.Sprintf("%s: failed %s", name, rule))
	}
	failure.Reason = strings.Join(texts, "; ")
	return failure
}
