package orders

import (
	"encoding/json"
)

// commandBody is the canonical payload both order managers freeze a strategy command by: a replay with the same
// command ID must carry the same body. The shared manager stores its SHA-256, the Hub journal the text itself.
func commandBody(v any) (string, error) {
	body, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	return string(body), nil
}
