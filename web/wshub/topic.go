package wshub

import (
	"encoding/json"
	"reflect"

	"github.com/banbox/banexg/utils"
	"github.com/google/jsonschema-go/jsonschema"
)

// Topic declares one message stream of a server: its name and the message payload type M. Every
// frame on the wire is {"topic":<name>,"data":<M>} plus an optional "id" echoing a client request.
// The declarations are the source of the generated TypeScript types (web/ui/src/lib/ws.gen.ts).
type Topic[M any] struct {
	Name string
	Doc  string
	// Types replaces the reflected schema of nested types that are too large or too runtime-specific
	// to expose verbatim in the generated TypeScript (optional).
	Types map[reflect.Type]*jsonschema.Schema
}

// Frame marshals msg into a frame; the result is shared by every receiver.
func (t Topic[M]) Frame(msg M) ([]byte, error) {
	data, err := utils.Marshal(msg)
	if err != nil {
		return nil, err
	}
	return t.FrameRaw(data), nil
}

// FrameRaw wraps an already marshaled payload.
func (t Topic[M]) FrameRaw(data []byte) []byte {
	return t.FrameRawID("", data)
}

// FrameRawID wraps an already marshaled payload as the reply to the client request id.
func (t Topic[M]) FrameRawID(id string, data []byte) []byte {
	raw := make([]byte, 0, len(data)+len(t.Name)+48)
	raw = append(raw, `{"topic":`...)
	raw = appendQuoted(raw, t.Name)
	if id != "" {
		raw = append(raw, `,"id":`...)
		raw = appendQuoted(raw, id)
	}
	raw = append(raw, `,"data":`...)
	raw = append(raw, data...)
	return append(raw, '}')
}

// FrameID marshals msg as the reply to the client request id.
func (t Topic[M]) FrameID(id string, msg M) ([]byte, error) {
	data, err := utils.Marshal(msg)
	if err != nil {
		return nil, err
	}
	return t.FrameRawID(id, data), nil
}

func appendQuoted(dst []byte, s string) []byte {
	b, _ := json.Marshal(s)
	return append(dst, b...)
}

// Desc is the type-erased declaration of a topic.
type Desc struct {
	Name, Doc string
	Schema    *jsonschema.Schema
}

// Desc describes the topic for the generators.
func (t Topic[M]) Desc() Desc {
	schema, err := jsonschema.For[M](&jsonschema.ForOptions{IgnoreInvalidTypes: true, TypeSchemas: t.Types})
	if err != nil {
		schema = &jsonschema.Schema{}
	}
	return Desc{Name: t.Name, Doc: t.Doc, Schema: schema}
}
