// Package sdkset is the single definition of the stable import set of strategy authors: which banbot packages a
// strategy project may import, whether the whole exported surface or only listed top-level names, and the
// snapshot of the exported symbols. The architecture guard (internal/archtest) enforces it and
// `banbot tool sdk-imports --json` exports it, both from the definitions here, so they cannot drift.
//
// Changing an exported name of these packages breaks every strategy project: the surface is snapshotted in
// sdk_import_set.txt, and a diff fails archtest.TestSDKImportSetSurface until the snapshot is regenerated on
// purpose:
//
//	UPDATE_SDK_SURFACE=1 go test ./internal/archtest/ -run TestSDKImportSetSurface
//
// Commit the regenerated file together with the migration note (bandoc strat_api_migration) of the change.
package sdkset

import (
	_ "embed"
	"slices"
	"sort"
	"strings"
)

// SchemaVersion is the version of the Export JSON shape.
const SchemaVersion = 1

// Module is the import path prefix of the banbot module.
const Module = "github.com/banbox/banbot"

// Package modes of the export.
const (
	// ModePackage: the whole exported surface of the package is stable.
	ModePackage = "package"
	// ModeSymbols: only the listed top-level names (and the methods of listed types) are stable.
	ModeSymbols = "symbols"
	// ModeTypes: the package is the data model of the engine; strategy code names its types and reads their fields
	// and methods but does not call its functions. It has no symbol snapshot and changes with the engine's notes.
	ModeTypes = "types"
	// ModeModule: another module versioned by go.mod, not by the surface snapshot.
	ModeModule = "module"
)

//go:embed sdk_import_set.txt
var snapshot string

// Packages is the stable import set: the package path below the module and the top-level names it is narrowed to
// (nil means the whole exported surface). banta (github.com/banbox/banta) is the indicator library of its own
// module and is not part of this list.
func Packages() map[string][]string {
	return map[string][]string{
		"strat":                     nil,                    // TradeStrat, Spec, Handlers, StratJob, DataEvent, order options, AddStratGroup
		"strat/kit":                 nil,                    // job / session helpers of time-series strategies
		"factor/core":               nil,                    // fcore: Plan, Session, Batch, indicator graph
		"factor/runner":             nil,                    // Registry, Default, Config, Params, Run
		"factor/stat":               nil,                    // BandConfig and spread statistics used by specs
		"factor/strategies/statarb": nil,                    // fstatarb: RegisterPairs / RegisterRollingPairs / RegisterBaskets...
		"factor/research":           {"ComboSpec", "Equal"}, // the return type of a custom factor definition
		"config":                    {"RunPolicyConfig"},
		"cli":                       {"RunCmd"},
		// core: the hyperparameter distributions of RunPolicyConfig.Def/DefInt
		"core": {"PNorm", "PNormF", "PUniform", "Param"},
		// market/calendar: the session and calendar helpers (the btime helpers moved here, strat/migrate rewrites to them)
		"market/calendar": {
			"InUTCWindow", "SessionDayIndex", "SessionStartMS", "MinutesIntoSession", "IsNearSessionEnd", "BarInUTCWindow",
			"BarTouchesUTCWeekdays", "NormalizeDayMinutes", "UTCSessionWindow", "NamedSession", "MinuteMS", "HourMS", "DayMS",
			"MinutesPerDay", "DayOfWeekUTC", "ISODayOfWeekUTC", "DaysInMonthUTC", "DaysFromMonthStartUTC",
			"DaysBeforeMonthEndUTC", "WeekOfMonthUTC", "InMonthRangeUTC", "IsFirstBarOfPeriodUTC", "IsLeapYearUTC",
			"IsMonthlyExpiryDayUTC", "IsNthWeekdayOfMonthUTC", "IsTurnOfMonthUTC", "LastWeekdayOfMonthUTC",
			"NthWeekdayOfMonthUTC", "UTCCalendarParts", "Calendar", "FullDay",
		},
	}
}

// DataTypePackages are packages whose data types appear in the signatures of the SDK (orm.Instrument of
// StratJob.Ins, ormo.InOutOrder of the order callbacks, errs.Error of Enter/Exit, ...). Strategy code names these
// types and reads their fields and methods; it does not call the engine functions of those packages.
func DataTypePackages() []string { return []string{"orm", "orm/ormo", "orm/fin", "orm/catalog"} }

// ExternalModules are imports of other modules a strategy may use next to the SDK: the indicator library, the
// logging pair of every banbot component (banexg/log writes through zap fields) and the shared error and venue
// types of banexg. They are versioned by go.mod, not by the surface snapshot.
func ExternalModules() []string {
	return []string{
		"github.com/banbox/banta", "github.com/banbox/banta/tav",
		"github.com/banbox/banexg", "github.com/banbox/banexg/errs",
		"github.com/banbox/banexg/log", "go.uber.org/zap",
	}
}

// Snapshot is the text of sdk_import_set.txt: one `pkg kind name` line per exported symbol of the stable set.
func Snapshot() string { return snapshot }

// SnapshotFile is the file name of the surface snapshot inside this package directory.
const SnapshotFile = "sdk_import_set.txt"

// Allowed reports whether a strategy source may import path: the standard library, the stable set, the data-type
// packages, the external modules, and the author's own packages (anything outside banbot and its sibling modules).
func Allowed(path string) bool {
	first, _, _ := strings.Cut(path, "/")
	if !strings.Contains(first, ".") {
		return true // standard library
	}
	if slices.Contains(ExternalModules(), path) {
		return true
	}
	prefix := Module + "/"
	if !strings.HasPrefix(path, prefix) {
		// banbot itself is "github.com/banbox/banbot"; other banbox modules are listed above, anything else is
		// the author's (or a third party's) package
		return !strings.HasPrefix(path, "github.com/banbox/banexg") && !strings.HasPrefix(path, "github.com/banbox/banta") &&
			path != Module
	}
	rel := strings.TrimPrefix(path, prefix)
	if _, ok := Packages()[rel]; ok {
		return true
	}
	return slices.Contains(DataTypePackages(), rel)
}

// Symbol is one exported name of a stable package. Kind is func, type, const, var or method (Name is then
// Type.Method).
type Symbol struct {
	Kind string `json:"kind"`
	Name string `json:"name"`
}

// Package is one entry of the export.
type Package struct {
	ImportPath string `json:"import_path"`
	Mode       string `json:"mode"`
	// Names is the narrowing list of ModeSymbols packages (top-level names); Symbols is the full pinned surface
	// (ModePackage and ModeSymbols only).
	Names   []string `json:"names,omitempty"`
	Symbols []Symbol `json:"symbols,omitempty"`
}

// Export is the machine-readable stable import set (`banbot tool sdk-imports --json`): the contract a consumer
// syncs its allowlist from. Packages are sorted by import path and symbols by kind and name.
type Export struct {
	SchemaVersion int       `json:"schema_version"`
	Module        string    `json:"module"`
	Packages      []Package `json:"packages"`
}

// ParseSnapshot reads the surface snapshot into symbols per package path.
func ParseSnapshot(text string) map[string][]Symbol {
	out := map[string][]Symbol{}
	for _, line := range strings.Split(strings.TrimSpace(text), "\n") {
		f := strings.Fields(line)
		if len(f) != 3 {
			continue
		}
		out[f[0]] = append(out[f[0]], Symbol{Kind: f[1], Name: f[2]})
	}
	return out
}

// Build assembles the export from the definitions and the embedded snapshot.
func Build() Export {
	syms := ParseSnapshot(snapshot)
	exp := Export{SchemaVersion: SchemaVersion, Module: Module}
	for rel, names := range Packages() {
		p := Package{ImportPath: Module + "/" + rel, Mode: ModePackage, Symbols: syms[rel]}
		if len(names) > 0 {
			p.Mode, p.Names = ModeSymbols, slices.Sorted(slices.Values(names))
		}
		sort.SliceStable(p.Symbols, func(i, j int) bool {
			a, b := p.Symbols[i], p.Symbols[j]
			return a.Kind < b.Kind || a.Kind == b.Kind && a.Name < b.Name
		})
		exp.Packages = append(exp.Packages, p)
	}
	for _, rel := range DataTypePackages() {
		exp.Packages = append(exp.Packages, Package{ImportPath: Module + "/" + rel, Mode: ModeTypes})
	}
	for _, path := range ExternalModules() {
		exp.Packages = append(exp.Packages, Package{ImportPath: path, Mode: ModeModule})
	}
	sort.Slice(exp.Packages, func(i, j int) bool { return exp.Packages[i].ImportPath < exp.Packages[j].ImportPath })
	return exp
}
