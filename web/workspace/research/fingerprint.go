package research

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"time"

	"github.com/banbox/banbot/core"
	"gopkg.in/yaml.v3"
)

// ConfigFingerprint hashes the canonical form of a configuration snapshot; nil when it is not a YAML mapping.
func ConfigFingerprint(snapshot string) any {
	var fields map[string]any
	if yaml.Unmarshal([]byte(snapshot), &fields) != nil || len(fields) == 0 {
		return nil
	}
	raw, err := yaml.Marshal(fields)
	if err != nil {
		return nil
	}
	return fmt.Sprintf("sha256:%x", sha256.Sum256(raw))
}

// InputFingerprint hashes everything a research backtest consumed: configuration, strategy and binary versions,
// window, pairs, periods and the separate flag. It is nil unless the inputs carry the config fingerprint,
// strategy version and time window.
func InputFingerprint(inputs map[string]any, startAt, stopAt int64, pairs, periods string, separate bool) any {
	if inputs["configFingerprint"] == nil || inputs["strategyVersion"] == nil ||
		inputs["timeWindow"] == nil {
		return nil
	}
	raw, err := json.Marshal([]any{"banbot-research-input-v1", inputs["configFingerprint"], inputs["strategyVersion"],
		inputs["binaryVersion"], startAt, stopAt, pairs, periods, separate})
	if err != nil {
		return nil
	}
	return fmt.Sprintf("sha256:%x", sha256.Sum256(raw))
}

// WithRuntime adds the binary version and run duration to the JSON info of a research task.
func WithRuntime(info string, elapsed time.Duration) string {
	fields := map[string]any{}
	if info != "" && (json.Unmarshal([]byte(info), &fields) != nil || fields == nil) {
		fields = map[string]any{"info": info}
	}
	fields["binaryVersion"] = core.Version
	fields["runDurationMS"] = elapsed.Milliseconds()
	raw, err := json.Marshal(fields)
	if err != nil {
		return info
	}
	return string(raw)
}
