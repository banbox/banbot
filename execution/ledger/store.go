package ledger

import (
	"encoding/json"

	_ "modernc.org/sqlite"
)

func Payload(v any) (string, error) { b, err := json.Marshal(v); return string(b), err }
