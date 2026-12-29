package report

import (
	"encoding/json"
	"os"
	"path/filepath"

	"github.com/banbox/banbot/opt"
)

// adviceLimit bounds the advice report read into a report detail.
const adviceLimit = 1 << 20

// LoadAdviceReport returns the advice.json of a report directory, or nil when the report has none or it is not
// one. The file is passed on as written.
func LoadAdviceReport(reportDir string) json.RawMessage {
	path := filepath.Join(reportDir, opt.AdviceFile)
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() > adviceLimit {
		return nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	var head struct {
		Mode string `json:"mode"`
	}
	if json.Unmarshal(data, &head) != nil || head.Mode == "" {
		return nil
	}
	return data
}
