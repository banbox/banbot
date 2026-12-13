package catalog

import (
	"time"

	"github.com/banbox/banbot/orm/ormtest"
)

// fastQuestWaits shortens the read-after-write wait of the QuestDB writes of the storage of c for a test.
func fastQuestWaits(c *Catalog, timeout time.Duration) {
	ormtest.FastWaitsTweak(timeout)(c.Storage().Visibility())
}

// fastQuestWaitsOn is fastQuestWaits for the catalogs created on db from now on.
func fastQuestWaitsOn(db *ormtest.MemInstrumentDB, timeout time.Duration) {
	db.VisTweaks = append(db.VisTweaks, ormtest.FastWaitsTweak(timeout))
}

// countQuestPolls counts the checks of every visibility wait of the storage of c; the waits themselves run as in
// production (or as scripted before).
func countQuestPolls(c *Catalog, polls *int) { ormtest.PollCountTweak(polls)(c.Storage().Visibility()) }

// countQuestPollsOn is countQuestPolls for the catalogs created on db from now on.
func countQuestPollsOn(db *ormtest.MemInstrumentDB, polls *int) {
	db.VisTweaks = append(db.VisTweaks, ormtest.PollCountTweak(polls))
}
