package config

import (
	"reflect"
	"strings"
	"testing"

	"github.com/google/jsonschema-go/jsonschema"
)

// minDocLen rejects placeholder descriptions ("TODO", "x"): a sentence is at least this many runes.
const minDocLen = 8

func docOK(text string) bool { return len([]rune(strings.TrimSpace(text))) >= minDocLen }

// walkDocStructs visits every struct type reachable from t once.
func walkDocStructs(t reflect.Type, seen map[reflect.Type]bool, visit func(reflect.Type, fieldInfo)) {
	for t.Kind() == reflect.Pointer || t.Kind() == reflect.Slice || t.Kind() == reflect.Array || t.Kind() == reflect.Map {
		t = t.Elem()
	}
	if t.Kind() != reflect.Struct || seen[t] {
		return
	}
	seen[t] = true
	for _, f := range infoOf(t).Fields {
		visit(t, f)
		walkDocStructs(f.Type, seen, visit)
	}
}

// Every configuration key has an English and a Chinese description: the struct keys through the doc and doc_zh
// tags, the advanced section keys through advancedDocs. A new key without text fails here, with no exceptions.
func TestEveryConfigKeyIsDocumented(t *testing.T) {
	walkDocStructs(reflect.TypeFor[Config](), map[reflect.Type]bool{}, func(st reflect.Type, f fieldInfo) {
		if !docOK(f.Doc) {
			t.Errorf("%s.%s (yaml key %q) has no doc tag", st.Name(), f.Name, f.Key)
		}
		if !docOK(fieldDocZh(st, f.Name)) {
			t.Errorf("%s.%s (yaml key %q) has no doc_zh tag", st.Name(), f.Name, f.Key)
		}
	})
	docs := advancedDocs()
	used := map[string]bool{}
	for _, section := range advancedSections() {
		for _, key := range section.Keys {
			id := section.Name + "." + key
			used[id] = true
			doc, ok := docs[id]
			if !ok || !docOK(doc.En) || !docOK(doc.Zh) {
				t.Errorf("advanced key %s has no English and Chinese description in advancedDocs", id)
			}
		}
	}
	for id := range docs {
		if !used[id] {
			t.Errorf("advancedDocs describes %s, which no advanced section accepts", id)
		}
	}
}

// The generated JSON Schema, which the web editor and the MCP tools serve, carries a description at every
// property, however deep.
func TestJSONSchemaDescribesEveryProperty(t *testing.T) {
	var walk func(s *jsonschema.Schema, path string)
	walk = func(s *jsonschema.Schema, path string) {
		if s == nil {
			return
		}
		for key, prop := range s.Properties {
			child := path + "." + key
			if !docOK(prop.Description) {
				t.Errorf("schema property %s has no description", child)
			}
			walk(prop, child)
		}
		walk(s.Items, path+"[]")
		if ap := s.AdditionalProperties; ap != nil && len(ap.Properties) > 0 {
			walk(ap, path+".<name>")
		}
	}
	walk(JSONSchema(), "")
}
