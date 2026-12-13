package gwlink

import (
	"slices"

	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/mcp/gateway"
)

// checkGatewayContract compares the exposure the robot's tools declare with what the gateway
// forwards. Account reads must all be registered (read level); forwardable writes depend on the
// robot's configuration, so a missing write is fine but an undeclared exposure is not.
func checkGatewayContract(r *mcp.Registry, c gateway.Contract) (problems []string) {
	for _, name := range c.AccountReads() {
		if !r.IsExposed(name, mcp.ExposeGateway) {
			problems = append(problems, name+" is not registered with gateway exposure")
		}
	}
	for _, name := range r.Exposed(mcp.ExposeGateway) {
		if !c.IsAccountRead(name) {
			problems = append(problems, name+" declares gateway exposure the gateway does not know")
		}
	}
	for _, name := range r.Exposed(mcp.ExposeGatewayWrite) {
		if !c.IsWriteAction(name) {
			problems = append(problems, name+" declares gateway write exposure the gateway does not know")
		}
	}
	for _, name := range c.WriteActions() {
		if tool, ok := r.Lookup(name); ok && !r.IsExposed(name, mcp.ExposeGatewayWrite) {
			problems = append(problems, tool.Name+" is registered without gateway write exposure")
		}
	}
	slices.Sort(problems)
	return problems
}
