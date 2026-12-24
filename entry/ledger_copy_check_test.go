package entry

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/core"
	hubpkg "github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/execution/venue"
	"github.com/banbox/banexg"
)

// ledgerCopyEnv names a directory of account ledgers to start-check against the banexg this binary is built with
// (scripts/check_ledger_scales.sh). The directory is only read: every account is checked on a private copy.
const ledgerCopyEnv = "BANBOT_LEDGER_CHECK_DIR"

// ledgerCheck writes comparable line of the report: "<account> <item> = <value>".
type ledgerCheck struct {
	t       *testing.T
	out     *strings.Builder
	account string
}

func (c ledgerCheck) line(item string, value any) {
	body, err := json.Marshal(value)
	if err != nil {
		c.t.Fatal(err)
	}
	fmt.Fprintf(c.out, "%s %s = %s\n", c.account, item, body)
}

// amounts records every balance, position and PnL figure of a snapshot, one per line.
func (c ledgerCheck) amounts(stage string, s ledger.AccountSnapshot) {
	c.line(stage+" cash.actual", s.AccountSettledCash)
	c.line(stage+" cash.unassigned", s.UnassignedCash)
	c.line(stage+" cash.pnl_reclassification", s.PnLReclassification)
	c.line(stage+" cash.strategies", s.SyntheticStrategyCash)
	c.line(stage+" cash.currencies", s.Currencies)
	for _, group := range []struct {
		name string
		lots []ledger.VirtualLot
	}{{"lot", s.Lots}, {"position", s.ActualPositions}, {"external", s.ExternalPositions}} {
		rows := make([]string, 0, len(group.lots))
		for _, lot := range group.lots {
			rows = append(rows, fmt.Sprintf("%s %s/%s/%s steps=%d basis=%s scale=%d", stage, group.name, lot.Strategy, lot.ID, lot.SignedSteps, lot.CostBasis, lot.Instrument.MoneyScale))
		}
		slices.Sort(rows)
		for _, row := range rows {
			fmt.Fprintf(c.out, "%s %s\n", c.account, row)
		}
	}
}

func readLedgerKey(t *testing.T, path string) (key ledger.AccountKey) {
	db, err := openReadOnlySQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var body string
	if err := db.QueryRow("SELECT key_json FROM exec_account LIMIT 1").Scan(&body); err != nil {
		t.Fatal(path, err)
	}
	if err := json.Unmarshal([]byte(body), &key); err != nil {
		t.Fatal(err)
	}
	return key
}

// storedFigures reads the figures of a ledger copy without starting anything.
func storedFigures(t *testing.T, path string, key ledger.AccountKey) ledger.AccountSnapshot {
	s, err := store.OpenStoreWithLeaseDir(path, key, filepath.Join(filepath.Dir(path), "check-leases"))
	if err != nil {
		t.Fatal(path, err)
	}
	defer s.Close()
	snapshot, err := s.Snapshot(context.Background())
	if err != nil {
		t.Fatal(path, err)
	}
	return snapshot
}

// checkDeclared derives every registered instrument as the Hub does at start and compares it with the registration.
func checkDeclared(c ledgerCheck, declaration hubHostDeclaration, key ledger.AccountKey, scales store.MoneyScales) (failures []string) {
	env := declaration.Env
	marketType, _ := sessionMarketType(key.VenueSessionIdentity, declaration.Exchange, env)
	request := hubpkg.HubAccountRegistration{Account: key, Env: env}
	config := declaration.config()
	config.Credential = nil
	dry := config
	if core.RealEnv(env) {
		// public market metadata only: no credential is needed or used to derive instruments
		request.Env = core.RunEnvDryRun
		request.Account.VenueSessionIdentity = venueSessionIdentity(declaration.Exchange, marketType, core.RunEnvDryRun)
	}
	markets, exchange, err := openHubVenue(request, dry, false, nil)
	if err != nil {
		return []string{"open venue: " + err.Error()}
	}
	defer markets.Close()
	if _, err := exchange.LoadMarkets(false, map[string]any{banexg.ParamContext: context.Background()}); err != nil {
		return []string{"load markets: " + err.Error()}
	}
	for _, unit := range declaration.Instruments {
		m, marketErr := exchange.GetMarket(unit.Symbol)
		if marketErr != nil || m == nil {
			failures = append(failures, fmt.Sprintf("%s: no market: %v", unit.Symbol, marketErr))
			continue
		}
		override, err := declaration.Markets[unit.Symbol].override()
		if err != nil {
			failures = append(failures, unit.Symbol+": "+err.Error())
			continue
		}
		rules := withUnderlying(exchange, m, profileRules(declaration.Exchange, declaration.Markets[unit.Symbol].Profile, unit.Instrument.Calendar, override))
		current, err := venue.InstrumentFromBanexgMarket(unit.Instrument.ID, m, settleCurrency(exchange, m), rules)
		if err != nil {
			c.line("venue-scale "+unit.Symbol, "unavailable: "+err.Error())
		} else {
			c.line("venue-scale "+unit.Symbol, current.MoneyScale)
		}
		expected, err := venue.InstrumentFromBanexgMarket(unit.Instrument.ID, m, settleCurrency(exchange, m), withScales(scales, rules))
		if err != nil {
			failures = append(failures, unit.Symbol+": "+err.Error())
			continue
		}
		c.line("ledger-scale "+unit.Symbol, expected.MoneyScale)
		if diff := hubInstrumentDiff(unit.Instrument, expected); diff != "" {
			failures = append(failures, unit.Symbol+": "+diff)
		} else if unit.Instrument.RuleBound() && unit.Instrument.Version != expected.Version {
			failures = append(failures, fmt.Sprintf("%s: rule version differs (registered %s, derived %s): the market metadata or rules changed", unit.Symbol, unit.Instrument.Version, expected.Version))
		}
	}
	return failures
}

// startDryRun starts the paper account of a ledger copy exactly as the Hub does and records its figures.
func startDryRun(c ledgerCheck, root string, declaration hubHostDeclaration, key ledger.AccountKey) error {
	config := declaration.config()
	body, err := json.Marshal(config)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	factory := newHubAccountFactory(root, filepath.Join(root, "leases"), false, true)
	binding, err := factory(ctx, hubpkg.HubAccountRegistration{Account: key, Env: declaration.Env, Configuration: body})
	if err != nil {
		return err
	}
	borrow := binding.Account.Borrow()
	snapshot, err := borrow.Snapshot(ctx)
	borrow.Release()
	if err != nil {
		binding.Shutdown()
		return err
	}
	c.amounts("started", snapshot)
	return binding.Shutdown()
}

func copyFile(t *testing.T, from, to string) {
	in, err := os.Open(from)
	if os.IsNotExist(err) {
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	out, err := os.OpenFile(to, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	if _, err := io.Copy(out, in); err != nil {
		t.Fatal(err)
	}
}

func TestLedgerCopyStartCheck(t *testing.T) {
	source := os.Getenv(ledgerCopyEnv)
	if source == "" {
		t.Skip("set " + ledgerCopyEnv + " to check copies of account ledgers (scripts/check_ledger_scales.sh)")
	}
	var ledgers []string
	if err := filepath.WalkDir(source, func(path string, entry fs.DirEntry, err error) error {
		if err == nil && !entry.IsDir() && entry.Name() == "ledger.db" {
			ledgers = append(ledgers, path)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if len(ledgers) == 0 {
		t.Fatal("no ledger.db under " + source)
	}
	var report strings.Builder
	failed := 0
	for _, path := range ledgers {
		root, err := os.MkdirTemp("", "banledger-")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { os.RemoveAll(root) })
		scratch := filepath.Join(root, "read")
		if err := os.MkdirAll(scratch, 0700); err != nil {
			t.Fatal(err)
		}
		for _, suffix := range []string{"", "-wal", "-shm"} {
			copyFile(t, path+suffix, filepath.Join(scratch, "ledger.db"+suffix))
		}
		copied := filepath.Join(scratch, "ledger.db")
		key := readLedgerKey(t, copied)
		name, _ := filepath.Rel(source, filepath.Dir(path))
		c := ledgerCheck{t: t, out: &report, account: key.VenueSessionIdentity + ":" + key.Account + " [" + name + "]"}
		scales, err := ledgerMoneyScales(context.Background(), copied)
		if err != nil {
			c.line("FAIL", err.Error())
			failed++
			continue
		}
		c.line("ledger-scales", scales.Currencies())
		c.amounts("stored", storedFigures(t, copied, key))

		body, err := os.ReadFile(filepath.Join(filepath.Dir(path), hubHostManifestName))
		if os.IsNotExist(err) {
			c.line("note", "no Hub registration beside the ledger (embedded account): figures only")
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		var declaration hubHostDeclaration
		if err := json.Unmarshal(body, &declaration); err != nil {
			t.Fatal(path, err)
		}
		failures := checkDeclared(c, declaration, key, scales)
		if len(failures) == 0 && declaration.Env == core.RunEnvDryRun {
			directory := hubAccountDirectory(root, key)
			if err := os.MkdirAll(directory, 0700); err != nil {
				t.Fatal(err)
			}
			for _, suffix := range []string{"", "-wal", "-shm"} {
				copyFile(t, path+suffix, filepath.Join(directory, "ledger.db"+suffix))
			}
			copyFile(t, filepath.Join(filepath.Dir(path), hubHostManifestName), filepath.Join(directory, hubHostManifestName))
			if err := startDryRun(c, root, declaration, key); err != nil {
				failures = append(failures, "start: "+err.Error())
			}
		}
		for _, failure := range failures {
			c.line("FAIL", failure)
		}
		if len(failures) > 0 {
			failed++
		} else {
			c.line("result", "OK")
		}
	}
	if file := os.Getenv(ledgerCopyEnv + "_REPORT"); file != "" {
		if err := os.WriteFile(file, []byte(report.String()), 0600); err != nil {
			t.Fatal(err)
		}
	} else {
		t.Log("\n" + report.String())
	}
	if failed > 0 {
		t.Errorf("%d of %d ledgers would not start; see the FAIL lines", failed, len(ledgers))
	}
}

func openReadOnlySQLite(path string) (*sql.DB, error) {
	return sql.Open("sqlite", (&url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "mode=ro&_pragma=busy_timeout(10000)"}).String())
}
