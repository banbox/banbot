package config

import (
	"fmt"
	"maps"
	"slices"
	"strings"
)

// LiveRoles are the per-account roles the dashboard API understands (web/live/common requireAccountRole).
var LiveRoles = []string{"read", "operate", "trade", "admin"}

// LiveAccessIssues is the static check of the API access settings a live run serves: the security options of
// api_server (APIServerConfig.Validate) and the per-account roles of the account users and api_server.users. An
// unknown role denies every write, so it is a warning, not an error. It reads no environment and opens nothing.
func (c *Config) LiveAccessIssues() []Issue {
	if c == nil {
		return nil
	}
	var issues []Issue
	if err := c.APIServer.Validate(); err != nil {
		issues = append(issues, *NewIssue(CodeAPIServerInvalid, "api_server", "%s", err.Error()))
	}
	role := func(field, value string) {
		if value != "" && !slices.Contains(LiveRoles, strings.ToLower(value)) {
			issue := NewIssue(CodeRoleUnknown, field, "unknown role (known: %s)", strings.Join(LiveRoles, ", "))
			issue.Severity = SeverityWarning
			issues = append(issues, *issue)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(c.Accounts)) {
		if account := c.Accounts[name]; account != nil && account.APIServer != nil {
			// the account name is the user name of this login
			if looksPaired(name) {
				issues = append(issues, *NewIssue(CodeAPIServerInvalid, "accounts."+name, "account names starting with %q cannot have a dashboard login: that prefix names paired AI client keys", PairedPrincipalPrefix))
			}
			role(fmt.Sprintf("accounts.%s.api_server.role", name), account.APIServer.Role)
		}
	}
	if c.APIServer != nil {
		for i, user := range c.APIServer.Users {
			if user == nil {
				continue
			}
			for _, account := range slices.Sorted(maps.Keys(user.AccRoles)) {
				role(fmt.Sprintf("api_server.users[%d].acc_roles.%s", i, account), user.AccRoles[account])
			}
		}
	}
	return issues
}
