package entry

import (
	"github.com/banbox/banbot/config"
)

// inspectVenueBinding is the static account binding of a live run: every account the policies trade binds to
// ONE trading venue session (config.BindAccount, the resolution the start runs in resolveAccountVenue), and a
// market with a broker that none of them trades is reported. The problems are typed (config.CodeAccountVenue,
// CodeAccountMarketType, CodeAccountSession, warning CodeMarketWithoutAccount) with the configuration path to fix.
func inspectVenueBinding(u *config.Config, plan RunPlan) []config.Issue {
	_, issues := u.BindAccounts(plan.Accounts)
	return issues
}
