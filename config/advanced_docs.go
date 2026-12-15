package config

import "maps"

// advDoc is the reference text of one advanced key, in English (JSON Schema, English guide) and Chinese
// (Chinese guide). Every key of advancedSections has one: TestEveryConfigKeyIsDocumented fails otherwise.
type advDoc struct{ En, Zh string }

// advancedDocs describes the keys of the advanced sections, keyed "<section>.<key>" where section is the
// advSection.Name that accepts the key. The tables are grouped by the sections they describe.
func advancedDocs() map[string]advDoc {
	docs := map[string]advDoc{}
	for _, part := range []map[string]advDoc{advDocsRuntime(), advDocsFactor(), advDocsPortfolio()} {
		maps.Copy(docs, part)
	}
	return docs
}
