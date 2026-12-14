package report

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	optreport "github.com/banbox/banbot/opt/report"
	"github.com/banbox/banbot/pkg/fsx"
	utils2 "github.com/banbox/banexg/utils"
)

type chartDataset struct {
	Label string    `json:"label"`
	Data  []float64 `json:"data"`
}

type chartData struct {
	Labels   []string       `json:"labels"`
	Datasets []chartDataset `json:"datasets"`
}

// LoadCard returns the card equity curves of a report: the compact card.json written with the
// report. Reports from before it existed are parsed from assets.html once and the result is
// cached as card.json.
func LoadCard(reportDirs []string) (reals, used []float64) {
	for _, dir := range reportDirs {
		if card, err := optreport.ReadCard(dir); err == nil && len(card.Reals) > 0 {
			return card.Reals, card.Used
		}
	}
	reportDir := FirstDir(reportDirs, "assets.html")
	assetPath := filepath.Join(reportDir, "assets.html")
	if reportDir == "" || !fsx.Exists(assetPath) {
		return nil, nil
	}
	reals, used, err := readAssetLines(assetPath, optreport.CardPoints)
	if err != nil || len(reals) == 0 {
		return nil, nil
	}
	_ = optreport.WriteCard(reportDir, optreport.Card{Reals: reals, Used: used})
	return reals, used
}

func readAssetLines(file string, maxPoints int) ([]float64, []float64, error) {
	content, err := os.ReadFile(file)
	if err != nil {
		return nil, nil, err
	}
	text := string(content)
	start := strings.Index(text, "chartData = ")
	keyLen := len("chartData = ")
	if start < 0 {
		start = strings.Index(text, "chartData=")
		keyLen = len("chartData=")
	}
	if start < 0 {
		return nil, nil, fmt.Errorf("chart data not found")
	}
	start += keyLen
	end := strings.Index(text[start:], "\n")
	if end < 0 {
		end = strings.Index(text[start:], ";")
	}
	if end < 0 {
		end = strings.Index(text[start:], "</script>")
	}
	if end < 0 {
		return nil, nil, fmt.Errorf("chart data not terminated")
	}
	var data chartData
	if err := utils2.UnmarshalString(strings.TrimSpace(text[start:start+end]), &data, utils2.JsonNumDefault); err != nil {
		return nil, nil, err
	}
	var reals, used []float64
	for _, ds := range data.Datasets {
		switch ds.Label {
		case "Real":
			reals = ds.Data
		case "Available":
			used = ds.Data
		}
	}
	if len(reals) == 0 && len(data.Datasets) > 0 {
		reals = data.Datasets[0].Data
	}
	return optreport.DownsampleSeries(reals, maxPoints), optreport.DownsampleSeries(used, maxPoints), nil
}
