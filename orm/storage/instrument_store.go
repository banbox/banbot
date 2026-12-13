package storage

// Instrument master storage.
//
// QuestDB: instrument_q holds every version (sid, ts) and is read with LATEST BY sid; a row with is_deleted is a
// tombstone. It is WAL: a write is followed by a targeted visibility wait, and a timeout is an error that leaves
// the written row (and any recovery marker) in place. The table is never compacted: old versions are the history
// back-tests read. symbol_alias_q is versioned per (source, raw_id, start_ms) the same way.
//
// TimescaleDB: instrument is the keyed current table (sid primary key from instrument_sid_seq, unique
// (scope, symbol)), instrument_ver the version history (sid, ts), symbol_alias a keyed table. ts is UTC
// microseconds. Writes are single statements, so a version and the current row change together.
const (
	InstrumentTableQ = "instrument_q"
	AliasTableQ      = "symbol_alias_q"
	NameTableQ       = "instrument_name_q"
)
