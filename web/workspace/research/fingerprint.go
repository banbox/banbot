package research

import (
	"encoding/json"
	"time"

	"github.com/banbox/banbot/core"
)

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
