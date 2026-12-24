package advice

import (
	"bytes"
	"encoding/json"
	"os"
	"testing"

	"github.com/google/jsonschema-go/jsonschema"
)

// The embedded schemas are generated from these structs. Regenerate with
// UPDATE_ADVICE_SCHEMA=1 go test ./llm/advice/ -run TestSchema
type baseAnswer struct {
	Action     string  `json:"action"`
	Confidence float64 `json:"confidence" jsonschema:"confidence in the decision, from 0 to 1"`
	Reason     string  `json:"reason" jsonschema:"short plain text, at most 300 characters"`
}

type postureSchema struct {
	baseAnswer
	AllowLong  bool    `json:"allow_long"`
	AllowShort bool    `json:"allow_short"`
	Ratio      float64 `json:"ratio" jsonschema:"size factor for new positions, from 0 to 1"`
}

type entrySchema struct {
	baseAnswer
	Ratio     *float64 `json:"ratio" jsonschema:"with reduce: fraction of the size to keep, above 0 and at most 1; otherwise null"`
	StopPrice *float64 `json:"stop_price" jsonschema:"optional closer stop with accept or reduce; otherwise null"`
}

type exitSchema struct {
	baseAnswer
	Ratio     *float64 `json:"ratio" jsonschema:"with reduce: fraction to close, above 0 and at most 1; otherwise null"`
	StopPrice *float64 `json:"stop_price" jsonschema:"with tighten_stop: the new stop; otherwise null"`
}

type proposeSchema struct {
	baseAnswer
	Ratio     *float64 `json:"ratio" jsonschema:"with long or short: fraction of the maximum size, above 0 and at most 1; otherwise null"`
	StopPrice *float64 `json:"stop_price" jsonschema:"with long or short: the stop price; otherwise null"`
}

func generate[T any](t *testing.T, actions ...any) []byte {
	t.Helper()
	s, err := jsonschema.For[T](nil)
	if err != nil {
		t.Fatal(err)
	}
	s.Properties["action"].Enum = actions
	data, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	return append(data, '\n')
}

func TestSchema(t *testing.T) {
	for kind, want := range map[Kind][]byte{
		KindPosture: generate[postureSchema](t, "normal", "reduce", "long_only", "short_only", "no_new"),
		KindEntry:   generate[entrySchema](t, "accept", "reduce", "skip"),
		KindExit:    generate[exitSchema](t, "hold", "reduce", "exit", "tighten_stop"),
		KindPropose: generate[proposeSchema](t, "long", "short", "none"),
	} {
		path := "schema/" + string(kind) + ".json"
		if os.Getenv("UPDATE_ADVICE_SCHEMA") != "" {
			if err := os.WriteFile(path, want, 0o644); err != nil {
				t.Fatal(err)
			}
			continue
		}
		got, ok := Schema(kind)
		if !ok || !bytes.Equal(got, want) {
			t.Errorf("%s is stale, regenerate it", path)
			continue
		}
		var s struct {
			Type                 string                     `json:"type"`
			Properties           map[string]json.RawMessage `json:"properties"`
			Required             []string                   `json:"required"`
			AdditionalProperties any                        `json:"additionalProperties"`
		}
		if err := json.Unmarshal(got, &s); err != nil {
			t.Fatal(err)
		}
		if s.Type != "object" || s.AdditionalProperties != false || len(s.Required) != len(s.Properties) {
			t.Errorf("%s is not a strict object schema: %s", path, got)
		}
		// every action of the schema is one Validate knows
		var action struct{ Enum []string }
		if err := json.Unmarshal(s.Properties["action"], &action); err != nil {
			t.Fatal(err)
		}
		for _, a := range action.Enum {
			if _, _, _, known := actionFields(kind, a); !known {
				t.Errorf("%s: schema action %s is unknown to Validate", kind, a)
			}
		}
	}
}
