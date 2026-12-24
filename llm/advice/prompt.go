package advice

import (
	"embed"
	"encoding/json"
)

// Prompt is a system prompt template. Changing its text requires a new Version.
type Prompt struct{ ID, Version, System string }

//go:embed prompts/*.txt schema/*.json
var assets embed.FS

// promptVersions is the version of the built-in prompt of each kind.
var promptVersions = map[Kind]string{KindPosture: "v2", KindEntry: "v3", KindExit: "v3", KindPropose: "v2"}

func knownKind(k Kind) bool {
	switch k {
	case KindPosture, KindEntry, KindExit, KindPropose:
		return true
	}
	return false
}

// PromptFor returns the built-in prompt of a kind.
func PromptFor(kind Kind) (Prompt, bool) {
	if !knownKind(kind) {
		return Prompt{}, false
	}
	version := promptVersions[kind]
	data, err := assets.ReadFile("prompts/" + string(kind) + "." + version + ".txt")
	if err != nil {
		return Prompt{}, false
	}
	return Prompt{ID: string(kind), Version: version, System: string(data)}, true
}

// Schema returns the JSON schema of the answer of a kind. It leaves numeric and length limits to the
// descriptions, because not every provider accepts them; Validate enforces them.
func Schema(kind Kind) (json.RawMessage, bool) {
	if !knownKind(kind) {
		return nil, false
	}
	data, err := assets.ReadFile("schema/" + string(kind) + ".json")
	if err != nil {
		return nil, false
	}
	return data, true
}
