package approval

import "github.com/banbox/banbot/config"

// ConfiguredRule is the rule a robot with this approval policy applies to an action of applicant on account, or
// nil. It is the selection the service itself uses, for tools that describe a configuration without a running
// robot; the applicant's level and account roles are judged by the caller.
func ConfiguredRule(policy config.LiveMCPApprovalConfig, account, applicant, action string) *config.LiveMCPApprovalRule {
	rule, _ := (&Service{Policy: policy}).configuredRule(Record{Account: account, Applicant: applicant, Action: action})
	return rule
}
