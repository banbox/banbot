package report

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"
)

// CardFile is the compact equity preview written next to assets.html. Task lists read it
// instead of parsing the full chart page of every task.
const CardFile = "card.json"

// CardPoints is the maximum number of points per series in a Card.
const CardPoints = 160

// CardSchemaVersion is the version of the card.json layout. A file without schema_version is version 0 (the
// layout before versioning, a subset of version 1) and is still read. Consumers ignore unknown fields.
const CardSchemaVersion = 1

// Card holds the downsampled Real and Available asset curves of one report.
type Card struct {
	SchemaVersion int       `json:"schema_version"`
	Reals         []float64 `json:"reals"`
	Used          []float64 `json:"used,omitempty"`
}

// NewCard downsamples the curves to at most CardPoints each.
func NewCard(reals, used []float64) Card {
	return Card{SchemaVersion: CardSchemaVersion, Reals: DownsampleSeries(reals, CardPoints), Used: DownsampleSeries(used, CardPoints)}
}

// WriteCard writes card.json into dir (temp file + rename). Series without values are skipped;
// nothing is written when there is no Real curve.
func WriteCard(dir string, card Card) error {
	card.SchemaVersion = CardSchemaVersion
	card.Reals = finiteOnly(card.Reals)
	card.Used = finiteOnly(card.Used)
	if len(card.Reals) == 0 {
		return nil
	}
	data, err := json.Marshal(card)
	if err != nil {
		return err
	}
	path := filepath.Join(dir, CardFile)
	tmp := path + ".tmp"
	if err = os.WriteFile(tmp, data, 0o644); err == nil {
		err = os.Rename(tmp, path)
	}
	if err != nil {
		_ = os.Remove(tmp)
	}
	return err
}

// ReadCard loads card.json from dir.
func ReadCard(dir string) (Card, error) {
	var card Card
	data, err := os.ReadFile(filepath.Join(dir, CardFile))
	if err != nil {
		return card, err
	}
	err = json.Unmarshal(data, &card)
	return card, err
}

func finiteOnly(values []float64) []float64 {
	for _, v := range values {
		if math.IsNaN(v) || math.IsInf(v, 0) {
			out := make([]float64, 0, len(values))
			for _, x := range values {
				if !math.IsNaN(x) && !math.IsInf(x, 0) {
					out = append(out, x)
				}
			}
			return out
		}
	}
	return values
}

// DownsampleSeries picks at most maxPoints evenly spaced values, keeping the first and last.
func DownsampleSeries(values []float64, maxPoints int) []float64 {
	if maxPoints <= 0 || len(values) <= maxPoints {
		return values
	}
	if maxPoints == 1 {
		return []float64{values[len(values)-1]}
	}
	step := float64(len(values)-1) / float64(maxPoints-1)
	result := make([]float64, 0, maxPoints)
	for i := 0; i < maxPoints; i++ {
		idx := int(step*float64(i) + 0.5)
		if idx >= len(values) {
			idx = len(values) - 1
		}
		result = append(result, values[idx])
	}
	return result
}
