package tool

import (
	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/factor/expr"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/fin"
	"github.com/spf13/cobra"
)

// ExprCatalogSchemaVersion is the schema_version of the `tool expr-catalog` payload. Adding a field does not bump it.
const ExprCatalogSchemaVersion = 1

// ExprCatalogPayload is the machine-readable metadata of the factor expression language: the functions with their
// call shape, the bar (K-line) columns per table family and the standard fundamentals fields with unit and sign.
type ExprCatalogPayload struct {
	SchemaVersion int                `json:"schema_version"`
	Functions     []ExprFunction     `json:"functions"`
	BarFamilies   []BarFamilyFields  `json:"bar_families"`
	Fundamentals  []fin.FinFieldMeta `json:"fundamentals"`
}

// ExprFunction is one function of the expression language. Inputs is the number of series arguments and Params the
// numeric parameters after them for operator-declared functions; both are null for the forms the front end lowers
// itself (mtf, ref, fin, member, group), which have only Signature. Every function returns a numeric series
// (Returns "series"; a condition is 1 or 0).
type ExprFunction struct {
	Name      string      `json:"name"`
	Aliases   []string    `json:"aliases"`
	Family    string      `json:"family"`
	Signature string      `json:"signature"`
	Doc       string      `json:"doc"`
	Inputs    *int        `json:"inputs"`
	Params    []ExprParam `json:"params" nullable:"true"` // null for the front-end forms (the signature is their only call shape)
	Returns   string      `json:"returns"`
}

// ExprParam is one numeric parameter. Kind is period (integer window), non_negative, positive, unit_interval or number.
type ExprParam struct {
	Name string `json:"name"`
	Kind string `json:"kind"`
}

// BarFamilyFields lists the columns of one bar table family (K-line fields), in declaration order. The columns
// `field`/`alias.name` of a kline binding read; custom extension columns of a table are not listed.
type BarFamilyFields struct {
	Family string     `json:"family"`
	Fields []BarField `json:"fields"`
}

// BarField is one K-line column: Type is float or int, Aggregation the rule used when bars are resampled
// (first, max, min, last, sum).
type BarField struct {
	Name        string `json:"name"`
	Type        string `json:"type"`
	Aggregation string `json:"aggregation"`
}

// NewExprCatalog is `tool expr-catalog --json`: offline metadata for editors and generators of factor expressions.
func NewExprCatalog() *cobra.Command {
	cmd := &cobra.Command{Use: "expr-catalog", Short: "list the expression functions, K-line fields and fundamentals fields (unit, sign) as JSON", Args: cobra.NoArgs}
	cmdkit.AddJSONQuery(cmd, func(*cobra.Command, []string) (any, error) { return BuildExprCatalog(), nil })
	return cmd
}

// BuildExprCatalog assembles the payload from the registries; it reads no database.
func BuildExprCatalog() ExprCatalogPayload {
	out := ExprCatalogPayload{SchemaVersion: ExprCatalogSchemaVersion, Functions: []ExprFunction{}, BarFamilies: []BarFamilyFields{}, Fundamentals: fin.FinFieldCatalog()}
	for _, h := range expr.Catalog() {
		fn := ExprFunction{Name: h.Name, Aliases: append([]string{}, h.Aliases...), Family: h.Family, Signature: h.Signature, Doc: h.Doc, Returns: "series"}
		if h.Inputs >= 0 {
			inputs := h.Inputs
			fn.Inputs = &inputs
			fn.Params = []ExprParam{}
			for i, name := range h.ParamNames {
				fn.Params = append(fn.Params, ExprParam{Name: name, Kind: h.ParamKinds[i]})
			}
		}
		out.Functions = append(out.Functions, fn)
	}
	for _, family := range orm.BarFamilies() {
		item := BarFamilyFields{Family: family.Name, Fields: []BarField{}}
		for _, name := range family.FieldNames() {
			field, _ := family.Field(name)
			item.Fields = append(item.Fields, BarField{Name: field.Name, Type: field.Type, Aggregation: field.Agg})
		}
		out.BarFamilies = append(out.BarFamilies, item)
	}
	return out
}
