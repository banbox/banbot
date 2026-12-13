package hub

import (
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/internal/lifecycle"
)

func (h *Hub) lifecycleSnapshot(key ledger.AccountKey) *lifecycle.Snapshot {
	h.mu.Lock()
	entry := h.accounts[key]
	h.mu.Unlock()
	if entry == nil {
		return nil
	}
	select {
	case <-entry.done:
		if entry.binding.Lifecycle != nil {
			snapshot := entry.binding.Lifecycle.Snapshot()
			return &snapshot
		}
	default:
	}
	return nil
}
