package gateway

import (
	"slices"
	"testing"

	"github.com/banbox/banbot/web/mcp"
)

// The contract is read from the exposure of the gateway's own registrations: every account read is a
// read-level tool, every forwardable write is registered, and operate tokens only get a subset.
func TestContractComesFromRegistrations(t *testing.T) {
	c := NewContract()
	r := mcp.NewRegistry("", "")
	registerTools(nil, r)
	registerWriteTools(nil, r)
	if len(c.AccountReads()) == 0 || len(c.WriteActions()) == 0 {
		t.Fatalf("empty contract: %v %v", c.AccountReads(), c.WriteActions())
	}
	for _, name := range c.AccountReads() {
		tool, ok := r.Lookup(name)
		if !ok || tool.Level != mcp.Read {
			t.Errorf("account read %s must be a registered read-level tool", name)
		}
		if c.IsWriteAction(name) {
			t.Errorf("%s is both a read and a write", name)
		}
	}
	for _, name := range c.WriteActions() {
		if tool, ok := r.Lookup(name); !ok || tool.Level < mcp.Operate {
			t.Errorf("write action %s must be registered at operate level or above", name)
		}
	}
	for _, name := range c.OperateActions() {
		if !c.IsWriteAction(name) {
			t.Errorf("operate action %s is not a write action", name)
		}
	}
	if c.IsWriteAction("close_all_orders") != true || slices.Contains(c.OperateActions(), "close_all_orders") {
		t.Error("close_all_orders needs a trade-level token")
	}
	for _, name := range []string{"get_operation", "list_operations"} {
		if !c.IsApprovalRead(name) || !slices.Contains(c.OperateActions(), name) {
			t.Errorf("%s must be an approval read available to operate tokens", name)
		}
	}
}
