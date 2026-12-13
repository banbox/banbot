package orders

import (
	"github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg/errs"
)

func (m *HubOrderMgr) SubmitsByIdentity() {}

func (m *SharedOrderMgr) SubmitsByIdentity() {}

// FreezeApprovedExit implements approvedCloser: the ordinary full exit does not read ExitReq.Amount, so the
// approved amount is frozen on the exit order.
func (o *SimBroker) FreezeApprovedExit(od *ormo.InOutOrder, tag string, amount float64) {
	o.setExit(od, 0, tag, o.orderType(), 0)
	od.Exit.Amount = amount
}

// PostApprovedExit implements approvedCloser.
func (o *SimBroker) PostApprovedExit(od *ormo.InOutOrder) (*ormo.InOutOrder, *errs.Error) {
	return o.postOrderExit(od)
}

func (m *HubOrderMgr) AccountKind() account.AccountKind { return account.AccountHub }

func (m *SharedOrderMgr) AccountKind() account.AccountKind { return account.AccountShared }

func (o *SimBroker) AccountKind() account.AccountKind { return account.AccountSim }

var (
	_ account.BarObserver       = (*SimBroker)(nil)
	_ account.OrderObservable   = (*SimBroker)(nil)
	_ account.PositionCloser    = (*SimBroker)(nil)
	_ account.OrderStamper      = (*HubOrderMgr)(nil)
	_ account.ApprovalEvidencer = (*HubOrderMgr)(nil)
	_ account.ApprovedCloser    = (*SimBroker)(nil)
	_ account.IdentityExiter    = (*HubOrderMgr)(nil)
	_ account.IdentityExiter    = (*SharedOrderMgr)(nil)
)
