package catalog

import (
	"time"

	"github.com/banbox/banbot/orm"
)

// fastQuestWaits shortens the read-after-write wait of the QuestDB writes of the storage of c for a test.
func fastQuestWaits(c *Catalog, timeout time.Duration) {
	orm.FastWaitsTweak(timeout)(c.Storage().Visibility())
}

// fastQuestWaitsOn is fastQuestWaits for the catalogs created on db from now on.
func fastQuestWaitsOn(db *memInstrumentDB, timeout time.Duration) {
	db.visTweaks = append(db.visTweaks, orm.FastWaitsTweak(timeout))
}

// countQuestPolls counts the checks of every visibility wait of the storage of c; the waits themselves run as in
// production (or as scripted before).
func countQuestPolls(c *Catalog, polls *int) { orm.PollCountTweak(polls)(c.Storage().Visibility()) }

// countQuestPollsOn is countQuestPolls for the catalogs created on db from now on.
func countQuestPollsOn(db *memInstrumentDB, polls *int) {
	db.visTweaks = append(db.visTweaks, orm.PollCountTweak(polls))
}
