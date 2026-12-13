package readmodel

import (
	"context"
	"slices"
	"strings"

	"github.com/banbox/banbot/orm/catalog"
)

// SIDEntry is the stable identity of one instrument: (scope, symbol) names it, sid is the number a database
// allocated for it. The sid of one identity differs between databases that never shared a SID registry.
type SIDEntry struct {
	Scope  string `json:"scope"`
	Symbol string `json:"symbol"`
	Sid    int32  `json:"sid"`
}

// SIDMapping is the export of (scope, symbol) -> sid, ordered by (scope, symbol).
type SIDMapping struct {
	SchemaVersion int        `json:"schema_version"`
	Source        string     `json:"source"` // "instrument" (live instruments of the database) or "registry" (SID registry)
	Backend       string     `json:"backend,omitempty"`
	Count         int        `json:"count"`
	Items         []SIDEntry `json:"items"`
}

// Mapping sources.
const (
	SIDSourceInstrument = "instrument"
	SIDSourceRegistry   = "registry"
)

func sortSIDs(items []SIDEntry) {
	slices.SortFunc(items, func(a, b SIDEntry) int {
		if c := strings.Compare(a.Scope, b.Scope); c != 0 {
			return c
		}
		return strings.Compare(a.Symbol, b.Symbol)
	})
}

// ExportSIDs exports the (scope, symbol) -> sid mapping of the live instruments; scope "" = every scope.
func (r *Reader) ExportSIDs(ctx context.Context, scope string) (*SIDMapping, error) {
	rows, err := catalog.On(r.q).ListInstruments(ctx, scope)
	if err != nil {
		return nil, err
	}
	out := &SIDMapping{SchemaVersion: SchemaVersion, Source: SIDSourceInstrument, Backend: r.Backend(), Items: make([]SIDEntry, 0, len(rows))}
	for _, ins := range rows {
		out.Items = append(out.Items, SIDEntry{Scope: ins.Scope, Symbol: ins.Symbol, Sid: ins.ID})
	}
	sortSIDs(out.Items)
	out.Count = len(out.Items)
	return out, nil
}

// SIDConflict is an identity both sides know under different sids.
type SIDConflict struct {
	Scope    string `json:"scope"`
	Symbol   string `json:"symbol"`
	Expected int32  `json:"expected"` // sid in the verified mapping
	Actual   int32  `json:"actual"`   // sid in the database
}

// SIDTaken is an identity the database lacks whose expected sid already belongs to another identity there.
type SIDTaken struct {
	Scope    string `json:"scope"`
	Symbol   string `json:"symbol"`
	Sid      int32  `json:"sid"`
	TakenBy  string `json:"taken_by_scope"`
	TakenSym string `json:"taken_by_symbol"`
}

// SIDVerification is the result of comparing a mapping with a database.
type SIDVerification struct {
	SchemaVersion int `json:"schema_version"`
	// OK is true when every entry of the mapping exists in the database under the same sid.
	OK        bool          `json:"ok"`
	Checked   int           `json:"checked"`
	Matched   int           `json:"matched"`
	Conflicts []SIDConflict `json:"conflicts"` // same identity, different sid: data of the two databases must not be mixed
	Missing   []SIDEntry    `json:"missing"`   // identity unknown to the database
	Taken     []SIDTaken    `json:"taken"`     // missing identity whose sid is used by another identity there
	// Extra counts database identities (within the scopes of the mapping) that the mapping does not list.
	Extra int `json:"extra"`
}

// CompareSIDs compares a mapping with the entries of a database. Only the scopes the mapping mentions are
// compared when counting extras, so a partial export can be verified against a larger database.
func CompareSIDs(want, have []SIDEntry) *SIDVerification {
	type key struct{ scope, symbol string }
	haveByKey := make(map[key]int32, len(have))
	haveBySid := make(map[int32]key, len(have))
	for _, e := range have {
		haveByKey[key{e.Scope, e.Symbol}] = e.Sid
		haveBySid[e.Sid] = key{e.Scope, e.Symbol}
	}
	res := &SIDVerification{SchemaVersion: SchemaVersion, Conflicts: []SIDConflict{}, Missing: []SIDEntry{}, Taken: []SIDTaken{}}
	wantKeys := make(map[key]bool, len(want))
	scopes := make(map[string]bool)
	for _, e := range want {
		k := key{e.Scope, e.Symbol}
		wantKeys[k] = true
		scopes[e.Scope] = true
		res.Checked++
		sid, ok := haveByKey[k]
		switch {
		case ok && sid == e.Sid:
			res.Matched++
		case ok:
			res.Conflicts = append(res.Conflicts, SIDConflict{Scope: e.Scope, Symbol: e.Symbol, Expected: e.Sid, Actual: sid})
		default:
			res.Missing = append(res.Missing, e)
			if owner, taken := haveBySid[e.Sid]; taken {
				res.Taken = append(res.Taken, SIDTaken{Scope: e.Scope, Symbol: e.Symbol, Sid: e.Sid, TakenBy: owner.scope, TakenSym: owner.symbol})
			}
		}
	}
	for _, e := range have {
		if scopes[e.Scope] && !wantKeys[key{e.Scope, e.Symbol}] {
			res.Extra++
		}
	}
	res.OK = len(res.Conflicts) == 0 && len(res.Missing) == 0
	return res
}

// VerifySIDs compares a mapping with the live instruments of the database.
func (r *Reader) VerifySIDs(ctx context.Context, want []SIDEntry) (*SIDVerification, error) {
	have, err := r.ExportSIDs(ctx, "")
	if err != nil {
		return nil, err
	}
	return CompareSIDs(want, have.Items), nil
}
