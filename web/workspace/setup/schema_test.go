package setup

import (
	"slices"
	"testing"

	"github.com/banbox/banbot/config"
)

// The form fields are UI placement on top of the configuration declaration: their kind and select options
// must agree with the struct tags of the key they edit.
func TestFormFieldsMatchSchema(t *testing.T) {
	for _, field := range formFields() {
		path, mapped := formSchemaPaths()[field.Key]
		if !mapped {
			continue // market.label / account.name select an entry, they are not keys
		}
		decl, ok := config.LookupField(path)
		if !ok {
			t.Fatalf("%s: configuration key %s is not declared", field.Key, path)
		}
		switch field.Kind {
		case "boolean":
			if decl.Kind != "bool" {
				t.Errorf("%s is a boolean field of a %s key", field.Key, decl.Kind)
			}
		case "number":
			if decl.Kind != "number" && decl.Kind != "integer" {
				t.Errorf("%s is a number field of a %s key", field.Key, decl.Kind)
			}
		case "select":
			if len(decl.Enum) == 0 {
				t.Errorf("%s is a select field of a key without an enum", field.Key)
			} else if !slices.Equal(field.Options, append([]string{""}, decl.Enum...)) {
				t.Errorf("%s options %v differ from the declared enum %v", field.Key, field.Options, decl.Enum)
			}
		case "text", "secret":
			if decl.Kind != "string" {
				t.Errorf("%s is a text field of a %s key", field.Key, decl.Kind)
			}
		}
	}
}
