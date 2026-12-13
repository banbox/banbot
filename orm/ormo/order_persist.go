package ormo

import (
	"context"

	utils2 "github.com/banbox/banexg/utils"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/sqlitex"
	"github.com/banbox/banexg/errs"
)

func (i *InOutOrder) IsDirty() bool {
	return i.DirtyExit || i.DirtyMain || i.DirtyEnter || i.DirtyInfo
}

// Save persists the order. In live mode the rows are written under ctx's values but not its cancellation: an
// order row is written before the order is sent and must not be abandoned half way.
func (i *InOutOrder) Save(ctx context.Context) *errs.Error {
	state := i.orderState()
	if state == nil {
		return errs.NewMsg(core.ErrRunTime, "order %s is not bound to an order state", i.Key())
	}
	if i.ID == 0 {
		state.addSimOrder()
	}
	if i.Status == InOutStatusFullExit && (i.Enter == nil || i.Enter.Filled == 0) && (i.Exit == nil || i.Exit.Filled == 0) {
		i.Status = InOutStatusDelete
	}
	if state.Live() {
		account := state.GetTaskAcc(i.TaskID)
		openOds, lock := state.GetOpenODs(account)
		lock.Lock()
		if i.Status < InOutStatusFullExit {
			openOds[i.ID] = i
		} else {
			delete(openOds, i.ID)
			state.DeleteOrderLock(i.Key())
		}
		lock.Unlock()
		oldId := i.ID
		err := i.saveToDb(ctx)
		if i.ID != oldId && i.Status < InOutStatusFullExit {
			lock.Lock()
			delete(openOds, oldId)
			openOds[i.ID] = i
			lock.Unlock()
		}
		if err != nil {
			return err
		}
	} else {
		i.saveToMem()
	}
	return nil
}

func (i *InOutOrder) saveToMem() {
	if i.ID == 0 {
		if i.Status == InOutStatusDelete {
			return
		}
		i.ID = i.orderState().NextFakeID()
	}
	state := i.orderState()
	account := state.GetTaskAcc(i.TaskID)
	openOds, lock := state.GetOpenODs(account)
	lock.Lock()
	if i.Status < InOutStatusFullExit {
		openOds[i.ID] = i
	} else {
		if _, ok := openOds[i.ID]; ok {
			delete(openOds, i.ID)
		}
		if i.Status == InOutStatusFullExit && i.Enter != nil && i.Enter.Filled > core.AmtDust {
			state.AddHistoricalOrder(i)
		}
	}
	lock.Unlock()
}

// orderPersistMark is what saveToDb has to put back when the transaction does not commit: the dirty flags and the
// database ids it may have assigned, so the order is saved again from the same state.
type orderPersistMark struct {
	id                                          int64
	enterID, enterInoutID                       int64
	exitID, exitInoutID                         int64
	dirtyInfo, dirtyMain, dirtyEnter, dirtyExit bool
}

func markOrderPersist(i *InOutOrder) orderPersistMark {
	m := orderPersistMark{id: i.ID, dirtyInfo: i.DirtyInfo, dirtyMain: i.DirtyMain, dirtyEnter: i.DirtyEnter, dirtyExit: i.DirtyExit}
	if i.Enter != nil {
		m.enterID, m.enterInoutID = i.Enter.ID, i.Enter.InoutID
	}
	if i.Exit != nil {
		m.exitID, m.exitInoutID = i.Exit.ID, i.Exit.InoutID
	}
	return m
}

// restore puts the order back to the marked state.
func (m orderPersistMark) restore(i *InOutOrder) {
	i.ID = m.id
	i.DirtyInfo = m.dirtyInfo
	i.DirtyMain = m.dirtyMain
	i.DirtyEnter = m.dirtyEnter
	i.DirtyExit = m.dirtyExit
	if i.Enter != nil {
		i.Enter.ID, i.Enter.InoutID = m.enterID, m.enterInoutID
	}
	if i.Exit != nil {
		i.Exit.ID, i.Exit.InoutID = m.exitID, m.exitInoutID
	}
}

// hasExitRow reports whether the exit leg is a real leg that has a row of its own.
func (i *InOutOrder) hasExitRow() bool { return i.Exit != nil && i.Exit.Symbol != "" }

// orderLeg names the rows of an order: the order itself (IOrder) and its entry and exit legs.
type orderLeg uint8

const (
	legMain orderLeg = iota + 1
	legEnter
	legExit
)

// orderRowOp is one row write of saveToDb: add or update of a leg. linkInout: the leg's InoutID is set to the
// order's database id first (the order was added by the preceding op).
type orderRowOp struct {
	leg       orderLeg
	add       bool
	linkInout bool
}

// planOrderRows lists, in write order, the row writes a save needs. A new order (ID 0) adds the order, then its
// legs linked to it (the exit only when it is a real leg); a stored order updates the legs the marked dirty flags
// name, and adds an exit leg that has no row yet. Pure: it reads the order but writes nothing.
func (i *InOutOrder) planOrderRows(mark orderPersistMark) []orderRowOp {
	if i.ID == 0 {
		ops := []orderRowOp{{leg: legMain, add: true}, {leg: legEnter, add: true, linkInout: true}}
		if i.hasExitRow() {
			ops = append(ops, orderRowOp{leg: legExit, add: true, linkInout: true})
		}
		return ops
	}
	var ops []orderRowOp
	if mark.dirtyMain {
		ops = append(ops, orderRowOp{leg: legMain})
	}
	if mark.dirtyEnter {
		ops = append(ops, orderRowOp{leg: legEnter})
	}
	if mark.dirtyExit && i.hasExitRow() {
		ops = append(ops, orderRowOp{leg: legExit, add: i.Exit.ID == 0})
	}
	return ops
}

// writeOrderRows executes planOrderRows inside the caller's transaction. mark holds the flags as they were
// before the write.
func (i *InOutOrder) writeOrderRows(ctx context.Context, sess *Queries, mark orderPersistMark) *errs.Error {
	for _, op := range i.planOrderRows(mark) {
		if err := i.writeOrderRow(ctx, sess, op); err != nil {
			return err
		}
	}
	return nil
}

func (i *InOutOrder) writeOrderRow(ctx context.Context, sess *Queries, op orderRowOp) *errs.Error {
	switch op.leg {
	case legMain:
		if op.add {
			return i.IOrder.saveAdd(ctx, sess)
		}
		return i.IOrder.saveUpdate(ctx, sess)
	case legEnter:
		if op.linkInout {
			i.Enter.InoutID = i.ID
		}
		if op.add {
			return i.Enter.saveAdd(ctx, sess)
		}
		return i.Enter.saveUpdate(ctx, sess)
	}
	if op.linkInout {
		i.Exit.InoutID = i.ID
	}
	if op.add {
		return i.Exit.saveAdd(ctx, sess)
	}
	return i.Exit.saveUpdate(ctx, sess)
}

func (i *InOutOrder) saveToDb(ctx context.Context) *errs.Error {
	if i.Status == InOutStatusDelete && i.ID == 0 {
		return nil
	}
	ctx = context.WithoutCancel(ctx)
	dirtyInfo := i.DirtyInfo
	var err *errs.Error
	_, err = i.GetInfoText()
	if err != nil {
		return err
	}
	// The flags are read after GetInfoText (it may set them); DirtyInfo is restored to its value before it.
	mark := markOrderPersist(i)
	mark.dirtyInfo = dirtyInfo
	var sess *Queries
	var conn *sqlitex.TrackedDB
	sess, conn, err = i.orderState().Conn(ctx, true)
	if err != nil {
		return err
	}
	defer conn.Close()
	tx, err_ := conn.BeginTx(ctx, nil)
	if err_ != nil {
		return errs.New(core.ErrDbExecFail, err_)
	}
	defer tx.Rollback()
	sess = sess.WithTx(tx)
	if i.Status == InOutStatusDelete {
		if err = sess.DelOrder(ctx, i); err != nil {
			return err
		}
		if err_ = tx.Commit(); err_ != nil {
			return errs.New(core.ErrDbExecFail, err_)
		}
		return nil
	}
	i.NanInfTo(0)
	committed := false
	defer func() {
		if !committed {
			mark.restore(i)
		}
	}()
	if err = i.writeOrderRows(ctx, sess, mark); err != nil {
		return err
	}
	if err_ = tx.Commit(); err_ != nil {
		return errs.New(core.ErrDbExecFail, err_)
	}
	committed = true
	i.DirtyMain = false
	i.DirtyEnter = false
	if mark.id == 0 || (mark.dirtyExit && i.hasExitRow()) {
		i.DirtyExit = false
	}
	return nil
}

func (i *InOutOrder) GetInfoText() (string, *errs.Error) {
	if i.OCOGroup != "" {
		i.loadInfo()
		if cur, _ := i.Info[OdInfoOCOGroup].(string); cur != i.OCOGroup {
			i.Info[OdInfoOCOGroup] = i.OCOGroup
			i.DirtyInfo = true
		}
	}
	if !i.DirtyInfo {
		return i.IOrder.Info, nil
	}
	if i.Info != nil && len(i.Info) > 0 {
		infoText, err_ := utils2.MarshalString(i.Info)
		if err_ != nil {
			return "", errs.New(errs.CodeUnmarshalFail, err_)
		}
		i.IOrder.Info = infoText
		i.DirtyInfo = false
		i.DirtyMain = true
		return infoText, nil
	}
	i.IOrder.Info = ""
	i.DirtyInfo = false
	i.DirtyMain = true
	return "", nil
}
