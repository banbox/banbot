package orders

// WatchEntry reports the outcome of the entry carrying commandID, submitted after this call: "" once the account
// owner accepted it, else the reason code it was dropped for (admission, size, ladder, owner refusal). Nothing is
// sent while the outcome is still open. The returned function ends the watch.
func (m *TSOrderMgr) WatchEntry(commandID string) (<-chan string, func()) {
	ch := make(chan string, 1)
	m.Mu.Lock()
	if m.entryWatch == nil {
		m.entryWatch = map[string]chan string{}
	}
	m.entryWatch[commandID] = ch
	m.Mu.Unlock()
	return ch, func() {
		m.Mu.Lock()
		if m.entryWatch[commandID] == ch {
			delete(m.entryWatch, commandID)
		}
		m.Mu.Unlock()
	}
}

// resolveEntryLocked answers the watcher of commandID, if any (m.mu held). The first answer wins.
func (m *TSOrderMgr) resolveEntryLocked(commandID, reason string) {
	if ch := m.entryWatch[commandID]; ch != nil {
		delete(m.entryWatch, commandID)
		ch <- reason
	}
}
