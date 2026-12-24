package control

import (
	"database/sql"
	"slices"
)

// The orders a script opened on a real account. Exits and stop tightening on them only reduce risk, so they need no
// pre-authorization: revoking or outliving a rule must not leave its positions without their loss-cut and guard.
// Opening always needs one. The kill switch and read-only accounts stop both.

// ownerKey separates the site's rules from local scripts of the same name.
func ownerKey(scriptID string, rule bool) string {
	if rule {
		return "rule:" + scriptID
	}
	return scriptID
}

// recordOwned writes down an entry before it is queued; commandID is the order manager's id of it.
func (g *ScriptPreAuthGuard) recordOwned(account, owner, commandID string) error {
	return g.store.Write(func(tx *sql.Tx) error {
		_, err := tx.Exec(`INSERT OR IGNORE INTO script_orders (account, script, command_id, order_id, created_at) VALUES (?,?,?,0,?)`,
			account, owner, commandID, g.now().UnixMilli())
		return err
	})
}

func (g *ScriptPreAuthGuard) setOwned(account, commandID string, orderID int64) error {
	return g.store.Write(func(tx *sql.Tx) error {
		_, err := tx.Exec(`UPDATE script_orders SET order_id=? WHERE account=? AND command_id=?`, orderID, account, commandID)
		return err
	})
}

func (g *ScriptPreAuthGuard) forgetOwned(account, commandID string) error {
	return g.store.Write(func(tx *sql.Tx) error {
		_, err := tx.Exec(`DELETE FROM script_orders WHERE account=? AND command_id=? AND order_id=0`, account, commandID)
		return err
	})
}

// ownedRows maps the recorded entry commands of owner to their order ids (0: not yet known).
func (g *ScriptPreAuthGuard) ownedRows(account, owner string) (map[string]int64, error) {
	rows, err := g.store.db.Query(`SELECT command_id, order_id FROM script_orders WHERE account=? AND script=?`, account, owner)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	res := map[string]int64{}
	for rows.Next() {
		var command string
		var id int64
		if err = rows.Scan(&command, &id); err != nil {
			return nil, err
		}
		res[command] = id
	}
	return res, rows.Err()
}

// ownedOrders are the order ids a script opened, resolving entries whose order was not known when they were queued.
func (s *RemoteCommandService) ownedOrders(account, owner string) map[int64]bool {
	g := ScriptPreAuthOf(s.Deps.Trading)
	if g == nil {
		return nil
	}
	rows, err := g.ownedRows(account, owner)
	if err != nil {
		return nil
	}
	var resolver commandOrders
	if mgr, merr := s.remoteOrderManager(account); merr == nil {
		resolver, _ = mgr.(commandOrders)
	}
	res := map[int64]bool{}
	for command, id := range rows {
		if id == 0 && resolver != nil {
			if found, ok := resolver.OrderIDByCommand(command); ok {
				id = found
				_ = g.setOwned(account, command, id)
			}
		}
		if id != 0 {
			res[id] = true
		}
	}
	return res
}

// protectable are the ids of owned open orders that a risk-reducing intent may touch without a pre-authorization:
// the named order, or every owned order of the symbol (side and carrier as asked).
func (s *RemoteCommandService) protectable(account string, sc *RemoteScript) []int64 {
	if _, _, readOnly := s.ScriptAccountMode(account); readOnly {
		return nil
	}
	if g := ScriptPreAuthOf(s.Deps.Trading); g == nil || g.KillSwitchPaused() != "" {
		return nil
	}
	owned := s.ownedOrders(account, ownerKey(sc.ID, sc.Rule))
	if sc.OrderID != 0 {
		if owned[sc.OrderID] {
			return []int64{sc.OrderID}
		}
		return nil
	}
	ids, err := s.scriptOpenOrderIDs(account, sc.Symbol, sc.Carrier, sc.Side)
	if err != nil {
		return nil
	}
	return slices.DeleteFunc(ids, func(id int64) bool { return !owned[id] })
}

// ScriptProtects reports whether an exit or stop intent of a script touches only positions it opened itself.
func (s *RemoteCommandService) ScriptProtects(account string, sc RemoteScript) bool {
	return len(s.protectable(account, &sc)) > 0
}

// ScriptEntryOrder is the order the entry intent with this command id created on account, once it is known.
func (s *RemoteCommandService) ScriptEntryOrder(account, scriptID, commandID string) (orderID int64, sharedLot string, ok bool) {
	mgr, err := s.remoteOrderManager(account)
	if err != nil {
		return 0, "", false
	}
	resolver, can := mgr.(commandOrders)
	if !can {
		return 0, "", false
	}
	cmd := RemoteCommand{Source: RemoteSourceScript, Principal: "script:" + scriptID, Account: account,
		Action: RemoteActionScriptEnter, Idempotency: commandID}
	if orderID, ok = resolver.OrderIDByCommand(entryCommandID(cmd)); !ok {
		return 0, "", false
	}
	return orderID, s.SharedLot(account, orderID), true
}

// SharedLot is the execution Hub lot of an open order, "" when it has none.
func (s *RemoteCommandService) SharedLot(account string, orderID int64) string {
	if s.Deps.Orders == nil {
		return ""
	}
	open, lock := s.Deps.Orders.GetOpenODs(account)
	lock.Lock()
	defer lock.Unlock()
	for _, od := range open {
		if od != nil && od.IOrder != nil && od.ID == orderID {
			return od.GetInfoString("shared_lot")
		}
	}
	return ""
}

// orderStrategy is the strategy of an open order, "" when it is not open.
func (s *RemoteCommandService) orderStrategy(account, symbol string, id int64) string {
	od, err := s.openScriptOrder(account, symbol, id)
	if err != nil {
		return ""
	}
	return od.Strategy
}
