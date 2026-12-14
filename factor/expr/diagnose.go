package expr

import (
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/pkg/exprlang"
)

// Severities of a Diagnostic.
const (
	SeverityError   = "error"
	SeverityWarning = "warning"
)

// Codes of a Diagnostic. A code is stable; the message is for people.
const (
	CodeSyntax          = "syntax"           // the text does not parse
	CodeArity           = "arity"            // a function got the wrong number or kind of arguments
	CodeUnknownFunction = "unknown_function" // no such function
	CodeUnknownBinding  = "unknown_binding"  // alias.field with an alias that is not declared in bindings
	CodeUnknownFactor   = "unknown_factor"   // factor.name without that definition
	CodeUnknownParam    = "unknown_param"    // param.name without that parameter
	CodeUnknownField    = "unknown_field"    // warning: a field the built-in catalog of the source does not list
	CodeInvalid         = "invalid"          // any other rule of the language or of the specification
)

// Diagnostic is one located problem of an expression specification. Path names the definition ("outputs.alpha",
// "lets.z", "bindings.kline", "params.k"); Line and Column are 1-based positions inside that definition's text (rune
// column) and 0 when the problem belongs to the declaration rather than a place in its text. It is also an error whose
// text is "path:line:column: message".
type Diagnostic struct {
	Severity string `json:"severity"`
	Code     string `json:"code"`
	Path     string `json:"path"`
	Line     int    `json:"line"`
	Column   int    `json:"column"`
	Message  string `json:"message"`
}

func (d *Diagnostic) Error() string {
	if d.Line == 0 {
		return d.Path + ": " + d.Message
	}
	return fmt.Sprintf("%s:%d:%d: %s", d.Path, d.Line, d.Column, d.Message)
}

// Diagnose compiles spec and reports what is wrong with it: the error that stops the compilation (the compiler stops
// at the first one, so there is at most one) or, when it compiles, the warnings (unknown_field). The result is empty
// for a clean specification. It does the same work as CompileNodes and reads no database.
func Diagnose(spec Spec) []Diagnostic {
	c, _, err := compileSpec(spec)
	if err != nil {
		var d *Diagnostic
		if errors.As(err, &d) {
			return []Diagnostic{*d}
		}
		return []Diagnostic{declarationDiagnostic(err)}
	}
	return c.fieldWarnings()
}

// declarationDiagnostic splits the "path: message" errors of the declaration checks (bindings, params, names).
func declarationDiagnostic(err error) Diagnostic {
	d := Diagnostic{Severity: SeverityError, Code: CodeInvalid, Message: err.Error()}
	if head, rest, ok := strings.Cut(d.Message, ": "); ok && head != "" && !strings.ContainsAny(head, " \t\n") {
		d.Path, d.Message = head, rest
	}
	return d
}

// KnownFields lists the built-in columns of a series source, nil for a source without a fixed column list (user
// series, fundamentals with their free-form line items). Custom columns of a source may exist beyond this list.
func KnownFields(source string) []string {
	switch source {
	case orm.SeriesSourceKline:
		// the bar families differ in their extra columns (crypto: quote, buy_volume, trade_num; stock: amount,
		// pre_close, limit_up ...): any family's column is built in
		var out []string
		for _, family := range orm.BarFamilies() {
			for _, name := range family.FieldNames() {
				if !containsName(out, name) {
					out = append(out, name)
				}
			}
		}
		return out
	case orm.SeriesSourceMarkKline, orm.SeriesSourceIndexKline, orm.SeriesSourcePremiumKline:
		return seriesFieldNames(orm.PriceKlineSeriesFields())
	case orm.SeriesSourceOpenInterest:
		return orm.DefaultOpenInterestFields()
	case orm.SeriesSourceFundingRate:
		return []string{"rate"}
	}
	return nil
}

func seriesFieldNames(fields []orm.SeriesField) []string {
	out := make([]string, len(fields))
	for i, f := range fields {
		out[i] = f.Name
	}
	return out
}

// fieldWarnings walks the parsed definitions for field reads (alias.field, the K-line shorthand and field("alias",
// "name")) and warns about names the built-in catalog of the bound source does not list.
func (c *compiler) fieldWarnings() []Diagnostic {
	var out []Diagnostic
	for _, name := range names(c.definitions) {
		path := c.paths[name]
		var visit func(e *exprlang.Node)
		check := func(e *exprlang.Node, alias, field string) {
			source := ""
			if b, ok := c.spec.Bindings[alias]; ok {
				source = b.Source
			} else if alias == "kline" && len(c.spec.Bindings) == 0 {
				source = orm.SeriesSourceKline
			}
			known := KnownFields(source)
			if known == nil || containsName(known, field) {
				return
			}
			line, col := exprlang.Locate(c.sources[path], e.Pos)
			out = append(out, Diagnostic{Severity: SeverityWarning, Code: CodeUnknownField, Path: path, Line: line, Column: col,
				Message: fmt.Sprintf("field %q is not a built-in column of source %q (%s); fine for a custom column", field, source, strings.Join(known, ", "))})
		}
		visit = func(e *exprlang.Node) {
			switch {
			case e.Kind == exprlang.Ref && !e.Quoted:
				if alias, field, ok := strings.Cut(e.Name, "."); ok && !strings.Contains(field, ".") {
					check(e, alias, field)
				}
			case e.Kind == exprlang.Call && e.Name == "field" && len(e.Args) == 2 && e.Args[0].Kind == exprlang.Str && e.Args[1].Kind == exprlang.Str:
				check(e, e.Args[0].Name, e.Args[1].Name)
			}
			for _, arg := range e.Args {
				visit(arg)
			}
		}
		visit(c.definitions[name])
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Path < out[j].Path })
	return out
}

func containsName(list []string, name string) bool {
	for _, item := range list {
		if item == name {
			return true
		}
	}
	return false
}
