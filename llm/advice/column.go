package advice

import (
	"database/sql/driver"
	"encoding/json"
	"fmt"
)

// jsonColumn stores a Verdict as JSON text.
type jsonColumn struct{ v *Verdict }

func (c jsonColumn) Value() (driver.Value, error) {
	data, err := json.Marshal(c.v)
	return string(data), err
}

func (c jsonColumn) Scan(src any) error {
	text, ok := src.(string)
	if !ok {
		return fmt.Errorf("advice: verdict column holds %T", src)
	}
	return json.Unmarshal([]byte(text), c.v)
}
