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

func (i *InOutOrder) Save() *errs.Error {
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
		err := i.saveToDb()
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

func (i *InOutOrder) saveToDb() *errs.Error {
	if i.Status == InOutStatusDelete && i.ID == 0 {
		return nil
	}
	dirtyInfo := i.DirtyInfo
	var err *errs.Error
	_, err = i.GetInfoText()
	if err != nil {
		return err
	}
	dirtyMain, dirtyEnter, dirtyExit := i.DirtyMain, i.DirtyEnter, i.DirtyExit
	var sess *Queries
	var conn *sqlitex.TrackedDB
	sess, conn, err = i.orderState().Conn(true)
	if err != nil {
		return err
	}
	defer conn.Close()
	tx, err_ := conn.BeginTx(context.Background(), nil)
	if err_ != nil {
		return errs.New(core.ErrDbExecFail, err_)
	}
	defer tx.Rollback()
	sess = sess.WithTx(tx)
	if i.Status == InOutStatusDelete {
		if err = sess.DelOrder(i); err != nil {
			return err
		}
		if err_ = tx.Commit(); err_ != nil {
			return errs.New(core.ErrDbExecFail, err_)
		}
		return nil
	}
	i.NanInfTo(0)
	oldID := i.ID
	oldEnterID, oldEnterInoutID := int64(0), int64(0)
	if i.Enter != nil {
		oldEnterID, oldEnterInoutID = i.Enter.ID, i.Enter.InoutID
	}
	oldExitID, oldExitInoutID := int64(0), int64(0)
	if i.Exit != nil {
		oldExitID, oldExitInoutID = i.Exit.ID, i.Exit.InoutID
	}
	committed := false
	defer func() {
		if committed {
			return
		}
		i.ID = oldID
		i.DirtyInfo = dirtyInfo
		i.DirtyMain = dirtyMain
		i.DirtyEnter = dirtyEnter
		i.DirtyExit = dirtyExit
		if i.Enter != nil {
			i.Enter.ID, i.Enter.InoutID = oldEnterID, oldEnterInoutID
		}
		if i.Exit != nil {
			i.Exit.ID, i.Exit.InoutID = oldExitID, oldExitInoutID
		}
	}()
	if i.ID == 0 {
		err = i.IOrder.saveAdd(sess)
		if err != nil {
			return err
		}
		i.Enter.InoutID = i.ID
		err = i.Enter.saveAdd(sess)
		if err != nil {
			return err
		}
		if i.Exit != nil && i.Exit.Symbol != "" {
			i.Exit.InoutID = i.ID
			err = i.Exit.saveAdd(sess)
			if err != nil {
				return err
			}
		}
	} else {
		if dirtyMain {
			err = i.IOrder.saveUpdate(sess)
			if err != nil {
				return err
			}
		}
		if dirtyEnter {
			err = i.Enter.saveUpdate(sess)
			if err != nil {
				return err
			}
		}
		if dirtyExit && i.Exit != nil && i.Exit.Symbol != "" {
			if i.Exit.ID == 0 {
				err = i.Exit.saveAdd(sess)
			} else {
				err = i.Exit.saveUpdate(sess)
			}
			if err != nil {
				return err
			}
		}
	}
	if err_ = tx.Commit(); err_ != nil {
		return errs.New(core.ErrDbExecFail, err_)
	}
	committed = true
	i.DirtyMain = false
	i.DirtyEnter = false
	if oldID == 0 || (dirtyExit && i.Exit != nil && i.Exit.Symbol != "") {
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
