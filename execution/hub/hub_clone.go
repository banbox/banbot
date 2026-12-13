package hub

import (
	"encoding"
	"encoding/json"
	"reflect"
	"strings"
	"time"

	"github.com/banbox/banbot/execution/dnum"
)


// hubCloner compiles a deep copy of T once per type. LocalHubPort copies every request and response with it so
// a caller never aliases Hub state (and the Hub never keeps a pointer into a caller's command), which is what
// the socket's serialization used to guarantee. The copy follows the JSON view of the wire types, so it
// matches a socket round trip: unexported and `json:"-"` fields are dropped, omitempty empties become nil.
// Types with their own encoding other than time.Time and dnum.Dec (immutable values) are copied through it.
func HubCloner[T any]() func(T) T {
	b := &cloneBuilder{memo: map[reflect.Type]*cloneNode{}}
	node := b.build(reflect.TypeFor[T]())
	if node.plain {
		return func(v T) T { return v }
	}
	return func(v T) T {
		var out T
		node.fn(reflect.ValueOf(&out).Elem(), reflect.ValueOf(&v).Elem())
		return out
	}
}


type cloneFn func(dst, src reflect.Value)


type cloneNode struct {
	fn    cloneFn
	plain bool // a plain assignment is an exact copy
}


type cloneBuilder struct{ memo map[reflect.Type]*cloneNode }


var (
	timeType       = reflect.TypeFor[time.Time]()
	decType        = reflect.TypeFor[dnum.Dec]()
	rawMessageType = reflect.TypeFor[json.RawMessage]()
	jsonMarshaler  = reflect.TypeFor[json.Marshaler]()
	textMarshaler  = reflect.TypeFor[encoding.TextMarshaler]()
)


func assignClone(dst, src reflect.Value) { dst.Set(src) }


func (b *cloneBuilder) build(t reflect.Type) *cloneNode {
	if n := b.memo[t]; n != nil {
		return n
	}
	n := &cloneNode{}
	b.memo[t] = n
	switch {
	case t == timeType || t == decType:
		n.fn, n.plain = assignClone, true
	case t == rawMessageType:
		b.buildKind(t, n) // a byte slice
	case t.Implements(jsonMarshaler) || reflect.PointerTo(t).Implements(jsonMarshaler) ||
		t.Implements(textMarshaler) || reflect.PointerTo(t).Implements(textMarshaler):
		n.fn = func(dst, src reflect.Value) {
			raw, err := json.Marshal(src.Interface())
			if err != nil {
				return
			}
			p := reflect.New(t)
			if json.Unmarshal(raw, p.Interface()) == nil {
				dst.Set(p.Elem())
			}
		}
	default:
		b.buildKind(t, n)
	}
	return n
}


func (b *cloneBuilder) buildKind(t reflect.Type, n *cloneNode) {
	switch t.Kind() {
	case reflect.Pointer:
		elem := b.build(t.Elem())
		n.fn = func(dst, src reflect.Value) {
			if src.IsNil() {
				return
			}
			p := reflect.New(t.Elem())
			elem.fn(p.Elem(), src.Elem())
			dst.Set(p)
		}
	case reflect.Slice:
		elem := b.build(t.Elem())
		n.fn = func(dst, src reflect.Value) {
			if src.IsNil() {
				return
			}
			out := reflect.MakeSlice(t, src.Len(), src.Len())
			if elem.plain {
				reflect.Copy(out, src)
			} else {
				for i := range src.Len() {
					elem.fn(out.Index(i), src.Index(i))
				}
			}
			dst.Set(out)
		}
	case reflect.Array:
		elem := b.build(t.Elem())
		n.fn = func(dst, src reflect.Value) {
			for i := range src.Len() {
				elem.fn(dst.Index(i), src.Index(i))
			}
		}
		n.plain = elem.plain
	case reflect.Map:
		key, elem := b.build(t.Key()), b.build(t.Elem())
		n.fn = func(dst, src reflect.Value) {
			if src.IsNil() {
				return
			}
			out := reflect.MakeMapWithSize(t, src.Len())
			for it := src.MapRange(); it.Next(); {
				k, v := it.Key(), it.Value()
				if !key.plain {
					k = reflect.New(t.Key()).Elem()
					key.fn(k, it.Key())
				}
				if !elem.plain {
					v = reflect.New(t.Elem()).Elem()
					elem.fn(v, it.Value())
				}
				out.SetMapIndex(k, v)
			}
			dst.Set(out)
		}
	case reflect.Interface:
		n.fn = func(dst, src reflect.Value) {
			if src.IsNil() {
				return
			}
			dyn := src.Elem()
			dynBuilder := &cloneBuilder{memo: map[reflect.Type]*cloneNode{}}
			node := dynBuilder.build(dyn.Type())
			if node.plain {
				dst.Set(dyn)
				return
			}
			out := reflect.New(dyn.Type()).Elem()
			node.fn(out, dyn)
			dst.Set(out)
		}
	case reflect.Struct:
		b.buildStruct(t, n)
	case reflect.Chan, reflect.Func, reflect.UnsafePointer:
		n.fn = func(reflect.Value, reflect.Value) {}
	default: // scalars
		n.fn, n.plain = assignClone, true
	}
}


type cloneField struct {
	index     int
	omitEmpty bool
	node      *cloneNode
}


func (b *cloneBuilder) buildStruct(t reflect.Type, n *cloneNode) {
	var fields []cloneField
	exact := true // every field is visible and plain
	for i := range t.NumField() {
		sf := t.Field(i)
		tag := sf.Tag.Get("json")
		if !sf.IsExported() || tag == "-" {
			exact = false
			continue
		}
		field := cloneField{index: i, omitEmpty: strings.Contains(tag, ",omitempty"), node: b.build(sf.Type)}
		exact = exact && field.node.plain
		fields = append(fields, field)
	}
	if exact {
		n.fn, n.plain = assignClone, true
		return
	}
	n.fn = func(dst, src reflect.Value) {
		for _, f := range fields {
			v := src.Field(f.index)
			if f.omitEmpty && cloneEmpty(v) {
				continue
			}
			f.node.fn(dst.Field(f.index), v)
		}
	}
}


func cloneEmpty(v reflect.Value) bool {
	switch v.Kind() {
	case reflect.Slice, reflect.Map, reflect.String, reflect.Array:
		return v.Len() == 0
	case reflect.Pointer, reflect.Interface:
		return v.IsNil()
	}
	return v.IsZero()
}
