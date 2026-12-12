package deploy

import (
	"crypto/sha256"
	"fmt"
	"io"
	"os"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banexg"
)

// FileRevision is the content revision ("sha256:<hex>") of the file at path.
func FileRevision(path string) (string, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer file.Close()
	digest := sha256.New()
	if _, err := io.Copy(digest, file); err != nil {
		return "", err
	}
	return fmt.Sprintf("sha256:%x", digest.Sum(nil)), nil
}

// SoleMarket returns the one market a managed paper deployment runs on: the configuration's only market,
// which must be a linear market with a broker. nil when the configuration does not have that shape.
func SoleMarket(root *config.Config) (string, *config.MarketConfig) {
	if root == nil || len(root.Markets) != 1 {
		return "", nil
	}
	for label, market := range root.Markets {
		if market != nil && market.Type == banexg.MarketLinear && market.TradeVenue() != "" {
			return label, market
		}
	}
	return "", nil
}

// Seed adds a run record without starting a process; tests use it to stage history.
func (m *Manager) Seed(records ...Record) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.runs == nil {
		m.runs = make(map[string]Record)
	}
	for _, record := range records {
		m.runs[record.ID] = record
	}
}
