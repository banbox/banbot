package deploy

import (
	"crypto/sha256"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"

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

// maxDeployMarkets bounds the markets of one managed deployment.
const maxDeployMarkets = 16

// MarketRef is one market of a managed deployment.
type MarketRef struct {
	Label  string
	Market *config.MarketConfig
}

// Venue is the trade venue (broker) the market's orders go to.
func (r MarketRef) Venue() string { return r.Market.TradeVenue() }

// DeployMarkets lists the markets a managed paper deployment runs on, by label: every market of the configuration,
// each with a market type and a trade venue. nil when the configuration does not have that shape (no market, more
// than maxDeployMarkets, a market without type or trade venue). Any market type qualifies: whether the venue can
// paper-trade it (its instruments, rules and a trading session) is decided by the deployment preflight, which fails
// the checks of a market the Hub cannot serve instead of refusing it here. Markets may differ in venue, calendar
// and currency; one broker session serves the markets of one venue (see PlanMarkets).
func DeployMarkets(root *config.Config) []MarketRef {
	if root == nil || len(root.Markets) == 0 || len(root.Markets) > maxDeployMarkets {
		return nil
	}
	refs := make([]MarketRef, 0, len(root.Markets))
	for _, label := range slices.Sorted(maps.Keys(root.Markets)) {
		market := root.Markets[label]
		if market == nil || market.Type == "" || market.TradeVenue() == "" {
			return nil
		}
		refs = append(refs, MarketRef{Label: label, Market: market})
	}
	return refs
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
