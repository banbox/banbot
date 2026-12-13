package deploy

import (
	"crypto/sha256"
	"fmt"
	"io"
	"os"

	"github.com/banbox/banbot/config"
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
// which must have a market type and a trade venue. nil when the configuration does not have that shape. Any
// market type qualifies: whether the venue can paper-trade it (its instruments, rules and a trading session) is
// decided by the deployment preflight, which fails the checks of a market the Hub cannot serve instead of
// refusing it here. One market is the limit: the run record, its journal identity and the live review name
// one broker session.
func SoleMarket(root *config.Config) (string, *config.MarketConfig) {
	if root == nil || len(root.Markets) != 1 {
		return "", nil
	}
	for label, market := range root.Markets {
		if market != nil && market.Type != "" && market.TradeVenue() != "" {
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
