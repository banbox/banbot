package entry

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"github.com/banbox/banbot/core"
	hubpkg "github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/execution/venue"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// LedgerCheckSchemaVersion is the schema_version of LedgerCheckReport (`tool check-ledger --json`).
const LedgerCheckSchemaVersion = 1

// Codes of a LedgerProblem. Each one stops the start of the account.
const (
	LedgerUnreadable          = "unreadable"
	LedgerMoneyScaleConflict  = "money_scale_conflict"
	LedgerOldContractUnits    = "old_contract_units"
	LedgerRuleVersionChanged  = "rule_version_changed" // for example OKX derivative ledgers of an earlier banexg
	LedgerInstrumentMismatch  = "instrument_mismatch"
	LedgerInverseRealTrading  = "inverse_real_trading"
	LedgerInstrumentUnderived = "instrument_unusable" // the venue's market can no longer be turned into a descriptor
)

// The checks of one ledger. Those not run for it are listed in LedgerReport.Unchecked.
const (
	ledgerCheckMoneyScale  = "money_scale"
	ledgerCheckInstruments = "instruments" // contract units, rule version, declared units, inverse real trading
)

// LedgerProblem is one reason the account of a ledger would be refused at start.
type LedgerProblem struct {
	Code       string `json:"code"`
	Instrument string `json:"instrument,omitempty"` // the venue symbol
	Message    string `json:"message"`
}

// LedgerReport is the pre-check of one ledger file.
type LedgerReport struct {
	Path       string          `json:"path"`
	Venue      string          `json:"venue_session,omitempty"`
	Account    string          `json:"account,omitempty"`
	Settlement string          `json:"settlement,omitempty"`
	Env        string          `json:"env,omitempty"`
	Refused    bool            `json:"refused"`
	Problems   []LedgerProblem `json:"problems"`
	// Unchecked names the checks that could not run, so that Refused=false does not speak for them.
	Unchecked []string `json:"unchecked,omitempty"`
	Note      string   `json:"note,omitempty"`
	// SizeBytes is the ledger file with its write-ahead log. Oversized marks one far beyond what a robot's history
	// takes, and Tables then lists what fills it, largest first. Size refuses nothing.
	SizeBytes int64         `json:"size_bytes"`
	Oversized bool          `json:"oversized,omitempty"`
	Tables    []LedgerTable `json:"tables,omitempty"`
}

// LedgerTable is one table of an oversized ledger, its indexes included.
type LedgerTable struct {
	Name  string `json:"name"`
	Bytes int64  `json:"bytes"`
	Rows  int64  `json:"rows"`
}

// ledgerTopTables bounds the tables listed for an oversized ledger.
const ledgerTopTables = 5

// ledgerOversizeBytes is the size from which a ledger is reported as oversized (var for tests).
var ledgerOversizeBytes int64 = 1 << 30

// LedgerCheckReport is the data of `tool check-ledger --json`.
type LedgerCheckReport struct {
	SchemaVersion int            `json:"schema_version"`
	Refused       bool           `json:"refused"`
	Ledgers       []LedgerReport `json:"ledgers"`
}

type venueFactory = func(string, map[string]interface{}) (banexg.Venue, *errs.Error)

// CheckLedgers reports, without writing or starting anything, whether the accounts of stored ledgers would be
// refused at start. path is a ledger.db or a directory searched for them (the Hub's <data dir>/execution); account,
// when set, keeps only that account's. Instrument checks need the Hub registration beside the ledger and the
// venue's public market metadata; no credential is read.
func CheckLedgers(ctx context.Context, path, account string) (*LedgerCheckReport, error) {
	return checkLedgers(ctx, path, account, nil)
}

func ledgerFiles(path string) (out []string, err error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return []string{path}, nil
	}
	err = filepath.WalkDir(path, func(file string, entry fs.DirEntry, err error) error {
		if err == nil && !entry.IsDir() && entry.Name() == "ledger.db" {
			out = append(out, file)
		}
		return err
	})
	return out, err
}

func checkLedgers(ctx context.Context, path, account string, newVenue venueFactory) (*LedgerCheckReport, error) {
	files, err := ledgerFiles(path)
	if err != nil {
		return nil, err
	}
	report := &LedgerCheckReport{SchemaVersion: LedgerCheckSchemaVersion, Ledgers: []LedgerReport{}}
	for _, file := range files {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		one := checkLedger(ctx, file, newVenue)
		if account != "" && one.Account != "" && one.Account != account {
			continue
		}
		one.Refused = len(one.Problems) > 0
		report.Refused = report.Refused || one.Refused
		report.Ledgers = append(report.Ledgers, one)
	}
	return report, nil
}

func checkLedger(ctx context.Context, path string, newVenue venueFactory) (out LedgerReport) {
	out = LedgerReport{Path: path, Problems: []LedgerProblem{}}
	fail := func(code, message string) {
		out.Problems = append(out.Problems, LedgerProblem{Code: code, Message: message})
	}
	out.measure(ctx)
	key, err := readLedgerKey(ctx, path)
	if err != nil {
		fail(LedgerUnreadable, err.Error())
		out.Unchecked = []string{ledgerCheckMoneyScale, ledgerCheckInstruments}
		return out
	}
	out.Venue, out.Account, out.Settlement = key.VenueSessionIdentity, key.Account, key.SettlementDomain
	scales, err := ledgerMoneyScales(ctx, path)
	if err != nil {
		code := LedgerUnreadable
		if errors.Is(err, store.ErrMoneyScaleConflict) {
			code = LedgerMoneyScaleConflict
		}
		fail(code, err.Error())
		out.Unchecked = []string{ledgerCheckInstruments}
		return out
	}
	var declaration hubHostDeclaration
	body, err := os.ReadFile(filepath.Join(filepath.Dir(path), hubHostManifestName))
	if err == nil {
		err = json.Unmarshal(body, &declaration)
	}
	if err != nil {
		out.Unchecked = []string{ledgerCheckInstruments}
		out.Note = "no Hub registration beside the ledger: its instruments cannot be checked"
		if !errors.Is(err, fs.ErrNotExist) {
			out.Note = "the Hub registration beside the ledger cannot be read: " + err.Error()
		}
		return out
	}
	out.Env = declaration.Env
	problems, err := checkDeclared(ctx, declaration, key, scales, newVenue, nil)
	if err != nil {
		out.Unchecked, out.Note = []string{ledgerCheckInstruments}, err.Error()
	}
	out.Problems = append(out.Problems, problems...)
	return out
}

// measure fills the size fields. A table listing that cannot be read leaves only the size: the other checks
// report an unreadable file.
func (r *LedgerReport) measure(ctx context.Context) {
	for _, suffix := range []string{"", "-wal"} {
		if info, err := os.Stat(r.Path + suffix); err == nil {
			r.SizeBytes += info.Size()
		}
	}
	if r.SizeBytes < ledgerOversizeBytes {
		return
	}
	r.Oversized = true
	absolute, err := filepath.Abs(r.Path)
	if err != nil {
		return
	}
	db, err := openReadOnlySQLite(absolute)
	if err != nil {
		return
	}
	defer db.Close()
	rows, err := db.QueryContext(ctx, `SELECT m.tbl_name, sum(s.pgsize) FROM dbstat s JOIN sqlite_master m ON m.name=s.name
GROUP BY m.tbl_name ORDER BY 2 DESC LIMIT ?`, ledgerTopTables)
	if err != nil {
		return
	}
	defer rows.Close()
	var tables []LedgerTable
	for rows.Next() {
		var table LedgerTable
		if rows.Scan(&table.Name, &table.Bytes) != nil {
			return
		}
		tables = append(tables, table)
	}
	if rows.Err() != nil || rows.Close() != nil {
		return
	}
	for i := range tables {
		// the name is one of this file's own tables, quoted as an identifier
		_ = db.QueryRowContext(ctx, `SELECT count(*) FROM "`+strings.ReplaceAll(tables[i].Name, `"`, `""`)+`"`).Scan(&tables[i].Rows)
	}
	r.Tables = tables
}

func openReadOnlySQLite(path string) (*sql.DB, error) {
	return sql.Open("sqlite", (&url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "mode=ro&_pragma=busy_timeout(10000)"}).String())
}

func readLedgerKey(ctx context.Context, path string) (key ledger.AccountKey, err error) {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return key, err
	}
	db, err := openReadOnlySQLite(absolute)
	if err != nil {
		return key, err
	}
	defer db.Close()
	var body string
	if err = db.QueryRowContext(ctx, "SELECT key_json FROM exec_account LIMIT 1").Scan(&body); err != nil {
		return key, fmt.Errorf("read the account of %s: %w", path, err)
	}
	return key, json.Unmarshal([]byte(body), &key)
}

// checkDeclared derives every registered instrument as the Hub does at start and compares it with the registration.
// err means the venue's metadata could not be had, so nothing was judged. scale, when set, is told the money scale
// the venue's current precision and the ledger give each symbol.
func checkDeclared(ctx context.Context, declaration hubHostDeclaration, key ledger.AccountKey, scales store.MoneyScales, newVenue venueFactory, scale func(item string, value any)) (problems []LedgerProblem, err error) {
	if scale == nil {
		scale = func(string, any) {}
	}
	env := declaration.Env
	marketType, _ := sessionMarketType(key.VenueSessionIdentity, declaration.Exchange, env)
	request := hubpkg.HubAccountRegistration{Account: key, Env: env}
	config := declaration.config()
	config.Credential = nil
	if core.RealEnv(env) {
		// public market metadata only: no credential is needed or used to derive instruments
		request.Env = core.RunEnvDryRun
		request.Account.VenueSessionIdentity = venueSessionIdentity(declaration.Exchange, marketType, core.RunEnvDryRun)
	}
	markets, exchange, err := openHubVenue(request, config, false, newVenue)
	if err != nil {
		return nil, fmt.Errorf("open venue: %w", err)
	}
	defer markets.Close()
	if _, loadErr := exchange.LoadMarkets(false, map[string]any{banexg.ParamContext: ctx}); loadErr != nil {
		return nil, fmt.Errorf("load markets: %s", loadErr.Short())
	}
	for _, unit := range declaration.Instruments {
		fail := func(code, message string) {
			problems = append(problems, LedgerProblem{Code: code, Instrument: unit.Symbol, Message: message})
		}
		if core.RealEnv(env) && unit.Instrument.IsInverse() {
			fail(LedgerInverseRealTrading, "real trading of an inverse (coin-margined) contract is refused")
		}
		m, marketErr := exchange.GetMarket(unit.Symbol)
		if marketErr != nil || m == nil {
			fail(LedgerInstrumentUnderived, fmt.Sprintf("no market: %v", marketErr))
			continue
		}
		override, err := declaration.Markets[unit.Symbol].override()
		if err != nil {
			fail(LedgerInstrumentUnderived, err.Error())
			continue
		}
		rules := withUnderlying(exchange, m, profileRules(declaration.Exchange, declaration.Markets[unit.Symbol].Profile, unit.Instrument.Calendar, override))
		if current, err := venue.InstrumentFromBanexgMarket(unit.Instrument.ID, m, settleCurrency(exchange, m), rules); err != nil {
			scale("venue-scale "+unit.Symbol, "unavailable: "+err.Error())
		} else {
			scale("venue-scale "+unit.Symbol, current.MoneyScale)
		}
		expected, err := venue.InstrumentFromBanexgMarket(unit.Instrument.ID, m, settleCurrency(exchange, m), withScales(scales, rules))
		switch {
		case errors.Is(err, venue.ErrOldContractUnits):
			fail(LedgerOldContractUnits, err.Error())
			continue
		case err != nil:
			fail(LedgerInstrumentUnderived, err.Error())
			continue
		}
		scale("ledger-scale "+unit.Symbol, expected.MoneyScale)
		if diff := hubInstrumentDiff(unit.Instrument, expected); diff != "" {
			fail(LedgerInstrumentMismatch, diff)
		} else if unit.Instrument.RuleBound() && unit.Instrument.Version != expected.Version {
			fail(LedgerRuleVersionChanged, fmt.Sprintf("registered %s, derived %s: the market metadata or rules changed", unit.Instrument.Version, expected.Version))
		}
	}
	return problems, nil
}
