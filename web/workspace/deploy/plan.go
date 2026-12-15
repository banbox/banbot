package deploy

import (
	"errors"
	"maps"
	"reflect"
	"slices"

	"github.com/banbox/banbot/config"
)

// errMarketAccounts is the refusal of an account assignment that cannot work: an unknown market label, an account
// that would trade several venues, or a venue split over several accounts.
var errMarketAccounts = errors.New("deploy_market_accounts")

// PlanMarket is one market of a deployment and the paper account whose broker session trades it.
type PlanMarket struct {
	Label   string `json:"label"`
	Venue   string `json:"venue"`
	Type    string `json:"type"`
	Account string `json:"account"`
}

// Plan maps the markets of a deployment onto its accounts: one account owns one broker session, so the markets
// of one trade venue share one account, and one account trades one venue and one market type.
type Plan struct {
	Markets  []PlanMarket
	Accounts []string // distinct, sorted
}

// PlanMarkets assigns an account to every market of root: request.Accounts[label], else request.Account. A
// single-market deployment is request.Account alone.
func PlanMarkets(root *config.Config, request Request) (Plan, error) {
	refs := DeployMarkets(root)
	if len(refs) == 0 {
		return Plan{}, errors.New("research and deployment market must match")
	}
	labels := make(map[string]bool, len(refs))
	for _, ref := range refs {
		labels[ref.Label] = true
	}
	for label, account := range request.Accounts {
		if !labels[label] || !AccountName.MatchString(account) {
			return Plan{}, errMarketAccounts
		}
	}
	plan := Plan{Markets: make([]PlanMarket, 0, len(refs))}
	accountVenue := make(map[string]string)
	accountType := make(map[string]string)
	venueAccount := make(map[string]string)
	for _, ref := range refs {
		account := request.Accounts[ref.Label]
		if account == "" {
			account = request.Account
		}
		venue := ref.Venue()
		if !AccountName.MatchString(account) || accountVenue[account] != "" && accountVenue[account] != venue ||
			venueAccount[venue] != "" && venueAccount[venue] != account {
			return Plan{}, errMarketAccounts
		}
		if declared := root.Accounts[account]; declared != nil && declared.Venue != "" && declared.Venue != venue {
			return Plan{}, errMarketAccounts
		}
		// one account drives one venue session: the markets of a venue that differ in market type would need an
		// account each, which a managed deployment does not write (use `bot trade` with accounts.<name>.market_type)
		if marketType, seen := accountType[account]; seen && marketType != ref.Market.Type {
			return Plan{}, errMarketAccounts
		}
		accountType[account] = ref.Market.Type
		accountVenue[account], venueAccount[venue] = venue, account
		plan.Markets = append(plan.Markets, PlanMarket{Label: ref.Label, Venue: venue, Type: ref.Market.Type, Account: account})
	}
	plan.Accounts = slices.Sorted(maps.Keys(accountVenue))
	return plan, nil
}

// AccountOf is the account of the market with label.
func (p Plan) AccountOf(label string) string {
	for _, market := range p.Markets {
		if market.Label == label {
			return market.Account
		}
	}
	return ""
}

// splitExecution separates the execution keys every account shares (the global `execution` section) from the keys
// where an account differs (written under that account); the shared keys are those equal for every account.
func splitExecution(per map[string]map[string]any) (map[string]any, map[string]map[string]any) {
	common := make(map[string]any)
	overrides := make(map[string]map[string]any)
	accounts := slices.Sorted(maps.Keys(per))
	if len(accounts) == 0 {
		return common, overrides
	}
	for key, value := range per[accounts[0]] {
		same := true
		for _, account := range accounts[1:] {
			other, ok := per[account][key]
			if !ok || !reflect.DeepEqual(value, other) {
				same = false
				break
			}
		}
		if same {
			common[key] = value
		}
	}
	for _, account := range accounts {
		for key, value := range per[account] {
			if _, shared := common[key]; shared {
				continue
			}
			if overrides[account] == nil {
				overrides[account] = make(map[string]any)
			}
			overrides[account][key] = value
		}
	}
	return common, overrides
}

// venueOf is the trade venue of the account's markets.
func (p Plan) venueOf(account string) string {
	for _, market := range p.Markets {
		if market.Account == account {
			return market.Venue
		}
	}
	return ""
}
