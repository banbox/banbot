package catalog

// showPending makes every written row of the in-memory QuestDB master visible (the WAL caught up).
func (d *memInstrumentDB) showPending() {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, v := range d.vers {
		v.Wait = 0
	}
	for _, v := range d.aliasVers {
		v.Wait = 0
	}
}
