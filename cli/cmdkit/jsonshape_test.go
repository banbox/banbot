package cmdkit

import (
	"encoding/json"
	"testing"
	"time"
)

type shapeLeaf struct {
	Names []string       `json:"names"`
	Attrs map[string]any `json:"attrs"`
}

type shapeRoot struct {
	List     []string          `json:"list"`
	Obj      map[string]string `json:"obj"`
	Omitted  []string          `json:"omitted,omitempty"`
	Null     []string          `json:"null" nullable:"true"`
	Hidden   []string          `json:"-"`
	Raw      json.RawMessage   `json:"raw"`
	Leaf     shapeLeaf         `json:"leaf"`
	Leaves   []shapeLeaf       `json:"leaves"`
	ByName   map[string]*shapeLeaf
	At       time.Time  `json:"at"`
	Any      any        `json:"any"`
	Pointer  *shapeLeaf `json:"pointer"`
	NilPtr   *shapeLeaf `json:"nil_ptr"`
	unexport []string
}

func TestNormalizeEmptyCollections(t *testing.T) {
	in := &shapeRoot{
		Leaves:  []shapeLeaf{{Attrs: map[string]any{"v": nil}}},
		ByName:  map[string]*shapeLeaf{"a": {}},
		Any:     shapeLeaf{},
		Pointer: &shapeLeaf{},
	}
	raw, err := json.Marshal(NormalizeEmptyCollections(in))
	if err != nil {
		t.Fatal(err)
	}
	const want = `{"list":[],"obj":{},"null":null,"raw":null,"leaf":{"names":[],"attrs":{}},"leaves":[{"names":[],"attrs":{"v":null}}],` +
		`"ByName":{"a":{"names":[],"attrs":{}}},"at":"0001-01-01T00:00:00Z","any":{"names":[],"attrs":{}},"pointer":{"names":[],"attrs":{}},"nil_ptr":null}`
	if string(raw) != want {
		t.Fatalf("got  %s\nwant %s", raw, want)
	}
	if in.List != nil || in.Leaves[0].Names != nil || in.Pointer.Names != nil {
		t.Fatal("the input must not be mutated")
	}
	// a value (not a pointer) payload and a nil payload
	if got, _ := json.Marshal(NormalizeEmptyCollections(shapeLeaf{})); string(got) != `{"names":[],"attrs":{}}` {
		t.Fatalf("value payload: %s", got)
	}
	if NormalizeEmptyCollections(nil) != nil {
		t.Fatal("nil stays nil")
	}
}
