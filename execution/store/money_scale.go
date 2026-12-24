package store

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
	"slices"
	"strings"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/internal/startfail"
)

// ErrMoneyScaleConflict refuses a ledger whose open records of one instrument use two money scales.
var ErrMoneyScaleConflict = startfail.Sentinel("money_scale_conflict", "execution: conflicting money scales in the account ledger")

// MoneyScales are the money scales an existing account ledger was written with. A persisted scale stays in force
// across upgrades: the precision a venue adapter reports for a currency may change (banexg derives it from the
// currency list instead of the loaded markets), and the descriptors the ledger compares must not.
//
// The zero value (a new ledger) pins nothing.
type MoneyScales struct {
	// currencies is the largest scale persisted per settlement currency: instruments the ledger has not seen use it.
	currencies map[string]int32
	// instruments is the scale each persisted instrument was written with.
	instruments map[string]pinnedScale
	// contractSizes is every contract size persisted per instrument. It is read by the owner of the ledger only and
	// does not travel to robots.
	contractSizes map[string][]dnum.Dec
}

// ContractSizes are the contract sizes the ledger's records of an instrument were written with, none when it has
// no record of it.
func (m MoneyScales) ContractSizes(instrument string) []dnum.Dec { return m.contractSizes[instrument] }

type pinnedScale struct {
	currency string
	scale    int32
}

// Lookup is the scale the ledger dictates for an instrument settled in currency: its own persisted one, else the
// largest persisted for the currency. ok is false when the ledger says nothing about the currency.
func (m MoneyScales) Lookup(instrument, currency string) (scale int32, ok bool) {
	if pinned, found := m.instruments[instrument]; found && pinned.currency == currency {
		return pinned.scale, true
	}
	scale, ok = m.currencies[currency]
	return scale, ok
}

// Empty reports a ledger that pins nothing.
func (m MoneyScales) Empty() bool { return len(m.currencies) == 0 }

// Currencies is the largest persisted scale per settlement currency.
func (m MoneyScales) Currencies() map[string]int32 {
	out := make(map[string]int32, len(m.currencies))
	for currency, scale := range m.currencies {
		out[currency] = scale
	}
	return out
}

// Mixed describes the currencies whose persisted instruments do not all use one scale, "" when there are none.
func (m MoneyScales) Mixed() string {
	var out []string
	for id, pinned := range m.instruments {
		if largest := m.currencies[pinned.currency]; pinned.scale != largest {
			out = append(out, fmt.Sprintf("%s keeps %d of %s (largest %d)", id, pinned.scale, pinned.currency, largest))
		}
	}
	slices.Sort(out)
	return strings.Join(out, ", ")
}

type moneyScalesWire struct {
	Currencies  map[string]int32
	Instruments map[string]moneyScaleWire `json:",omitempty"`
}

type moneyScaleWire struct {
	Currency string
	Scale    int32
}

// MarshalJSON carries the scales from the owner of a ledger to a robot.
func (m MoneyScales) MarshalJSON() ([]byte, error) {
	wire := moneyScalesWire{Currencies: m.currencies, Instruments: map[string]moneyScaleWire{}}
	for id, pinned := range m.instruments {
		wire.Instruments[id] = moneyScaleWire{pinned.currency, pinned.scale}
	}
	return json.Marshal(wire)
}

func (m *MoneyScales) UnmarshalJSON(body []byte) error {
	var wire moneyScalesWire
	if err := json.Unmarshal(body, &wire); err != nil {
		return err
	}
	*m = MoneyScales{currencies: wire.Currencies, instruments: map[string]pinnedScale{}}
	for id, value := range wire.Instruments {
		m.instruments[id] = pinnedScale{value.Currency, value.Scale}
	}
	return nil
}

// Sources of a persisted descriptor, most authoritative first.
const (
	scaleFromPosition = iota // actual, external and open lot positions: every write compares against them
	scaleFromRegistration
	scaleFromRecord // pending definitions, working orders, the latest plan, closed lots, checkpoints
	scaleSources
)

type scaleScan struct {
	seen  [scaleSources]map[string]pinnedScale
	max   map[string]int32
	sizes map[string][]dnum.Dec
}

func (s *scaleScan) addSize(id string, size dnum.Dec) {
	if size.IsPositive() && !slices.ContainsFunc(s.sizes[id], size.Equal) {
		s.sizes[id] = append(s.sizes[id], size)
	}
}

func (s *scaleScan) add(source int, id, currency string, scale int32) error {
	if old, ok := s.max[currency]; !ok || scale > old {
		s.max[currency] = scale
	}
	old, ok := s.seen[source][id]
	if ok && old.scale != scale && source == scaleFromPosition {
		return startfail.Refuse(fmt.Errorf("%w: it holds open positions of instrument %s with money_scale %d and %d; no descriptor can match both, so the account is not started: restore the ledger from a backup, or flatten the account at the venue, stop the robot and run `banbot tool new-ledger <data dir> --name <robot> --force-with-open-positions`", ErrMoneyScaleConflict, id, min(old.scale, scale), max(old.scale, scale)),
			"money_scale_conflict", map[string]any{"instrument": id, "scales": []int32{min(old.scale, scale), max(old.scale, scale)}})
	}
	if !ok || scale > old.scale {
		s.seen[source][id] = pinnedScale{currency, scale}
	}
	return nil
}

// walk records every instrument descriptor found in a decoded JSON document.
func (s *scaleScan) walk(source int, value any) error {
	switch node := value.(type) {
	case []any:
		for _, child := range node {
			if err := s.walk(source, child); err != nil {
				return err
			}
		}
	case map[string]any:
		id, hasID := node["ID"].(string)
		currency, hasCurrency := node["SettlementCurrency"].(string)
		number, hasScale := node["MoneyScale"].(json.Number)
		if _, isDescriptor := node["QuantityStep"]; hasID && hasCurrency && hasScale && isDescriptor && id != "" && currency != "" {
			scale, err := number.Int64()
			if err != nil || scale < 0 || scale > 18 {
				return fmt.Errorf("execution: persisted instrument %s has money_scale %s outside 0..18", id, number)
			}
			if text, ok := node["ContractSize"].(string); ok {
				size, err := dnum.NewFromString(text)
				if err != nil {
					return fmt.Errorf("execution: persisted instrument %s has contract size %q", id, text)
				}
				s.addSize(id, size)
			}
			return s.add(source, id, currency, int32(scale))
		}
		for _, child := range node {
			if err := s.walk(source, child); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *scaleScan) payload(source int, body string) error {
	if isBinaryPayload(body) {
		if body[1] != tagOrder {
			return nil
		}
		order, err := decodeOrderIntent(body)
		if err != nil {
			return err
		}
		i := order.Instrument
		s.addSize(i.ID, i.ContractSize)
		return s.add(source, i.ID, i.SettlementCurrency, i.MoneyScale)
	}
	var doc any
	d := json.NewDecoder(strings.NewReader(body))
	d.UseNumber()
	if err := d.Decode(&doc); err != nil {
		return fmt.Errorf("execution: malformed ledger payload: %w", err)
	}
	return s.walk(source, doc)
}

// ReadMoneyScales reads the money scales persisted in the ledger file of an account without opening it for writing,
// so it works before the account is started and while its owner runs. A path without a ledger ("" or no file) pins
// nothing.
func ReadMoneyScales(ctx context.Context, path string) (MoneyScales, error) {
	var none MoneyScales
	if path == "" {
		return none, nil
	}
	if _, err := os.Stat(path); errors.Is(err, fs.ErrNotExist) {
		return none, nil
	} else if err != nil {
		return none, err
	}
	dbPath := filepath.ToSlash(filepath.Clean(path))
	if !strings.HasPrefix(dbPath, "/") {
		dbPath = "/" + dbPath
	}
	dsn := (&url.URL{Scheme: "file", Path: dbPath, RawQuery: url.Values{"mode": {"ro"}, "_pragma": {"busy_timeout(10000)"}}.Encode()}).String()
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return none, err
	}
	defer db.Close()
	scan := &scaleScan{max: map[string]int32{}, sizes: map[string][]dnum.Dec{}}
	for i := range scan.seen {
		scan.seen[i] = map[string]pinnedScale{}
	}
	var tables int
	if err := db.QueryRowContext(ctx, "SELECT count(*) FROM sqlite_master WHERE type='table' AND name='exec_position'").Scan(&tables); err != nil {
		return none, fmt.Errorf("execution: read money scales of %s: %w", path, err)
	}
	if tables == 0 {
		return none, nil
	}
	queries := []struct {
		source int
		query  string
	}{
		{scaleFromPosition, "SELECT payload FROM exec_position"},
		{scaleFromPosition, "SELECT payload FROM exec_external_position"},
		{scaleFromPosition, "SELECT payload FROM exec_lot WHERE quantity<>0"},
		// the registration record of a Hub account (execution/account.RegistrationStrategy)
		{scaleFromRegistration, "SELECT payload FROM exec_checkpoint WHERE kind='strategy' AND strategy='hub-registration' AND name='current-v1'"},
		{scaleFromRecord, "SELECT payload FROM exec_checkpoint WHERE kind='strategy'"},
		{scaleFromRecord, "SELECT payload FROM exec_lot WHERE quantity=0"},
		{scaleFromRecord, "SELECT payload FROM exec_order WHERE state IN ('Prepared','Sending','Unknown','Acknowledged','Partial','CancelPending')"},
		{scaleFromRecord, "SELECT payload FROM exec_plan ORDER BY sequence DESC LIMIT 1"},
	}
	for _, q := range queries {
		if err := scan.query(ctx, db, q.source, q.query); err != nil {
			return none, fmt.Errorf("execution: read money scales of %s: %w", path, err)
		}
	}
	out := MoneyScales{currencies: scan.max, instruments: map[string]pinnedScale{}, contractSizes: scan.sizes}
	for source := scaleSources - 1; source >= 0; source-- {
		for id, pinned := range scan.seen[source] {
			out.instruments[id] = pinned
		}
	}
	return out, nil
}

func (s *scaleScan) query(ctx context.Context, db *sql.DB, source int, query string) error {
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var body []byte
		if err := rows.Scan(&body); err != nil {
			return err
		}
		if err := s.payload(source, string(body)); err != nil {
			return err
		}
	}
	return rows.Err()
}
