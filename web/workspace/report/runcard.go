package report

import (
	"encoding/json"
	"os"
	"path/filepath"

	optreport "github.com/banbox/banbot/opt/report"
)

// runCardLimit bounds the run card read into a report detail.
const runCardLimit = 1 << 20

// LoadRunCard returns the run_card.json of a report directory, or nil when the report has none or it is not a card
// of a known schema. The card is passed on as written.
func LoadRunCard(reportDir string) json.RawMessage {
	path := filepath.Join(reportDir, optreport.RunCardFile)
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() > runCardLimit {
		return nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	var head struct {
		SchemaVersion int `json:"schema_version"`
	}
	if json.Unmarshal(data, &head) != nil || head.SchemaVersion != optreport.RunCardSchemaVersion {
		return nil
	}
	return data
}
