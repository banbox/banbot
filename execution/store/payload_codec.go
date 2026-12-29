package store

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/market/rule"
)

// A durable store keeps the three hottest payloads, the frozen order definition (exec_order.payload) and the
// ExchangeFill and OrderState events (exec_event.payload), in a compact versioned binary form instead of JSON text: no
// reflection, no number formatting, and byte equality is the idempotency check. The memory store keeps JSON
// because its records are archived as JSON documents.
//
// Layout: payloadBinary, the type tag, then the fields in declaration order. Strings are uvarint-length
// prefixed, integers zigzag varints, decimals dnum canonical, booleans one byte. Sub-documents that are rare
// and structurally open (option and bond terms, portfolio risk, native conditional terms) are embedded as
// length-prefixed JSON so their evolution stays with their own types. Every other stored payload and every
// event kind not listed here stays JSON; a reader tells the forms apart by the first byte, which no JSON
// document can start with.
const (
	payloadBinary byte = 0x01
	tagOrder      byte = 'O'
	tagFill       byte = 'F'
	tagState      byte = 'S'
)

var errPayloadFormat = errors.New("execution: malformed binary payload")

// isBinaryPayload reports the compact form.
func isBinaryPayload(p string) bool { return len(p) > 1 && p[0] == payloadBinary }

// bindPayload is the SQL value of a payload: the compact form is a BLOB, JSON stays TEXT.
func bindPayload(p string) any {
	if isBinaryPayload(p) {
		return []byte(p)
	}
	return p
}

type payloadWriter struct{ b []byte }

func (w *payloadWriter) str(s string) {
	w.b = binary.AppendUvarint(w.b, uint64(len(s)))
	w.b = append(w.b, s...)
}
func (w *payloadWriter) i64(v int64)    { w.b = binary.AppendVarint(w.b, v) }
func (w *payloadWriter) dec(d dnum.Dec) { w.b = d.AppendCanonical(w.b) }
func (w *payloadWriter) flag(v bool) {
	if v {
		w.b = append(w.b, 1)
	} else {
		w.b = append(w.b, 0)
	}
}

// doc writes an optional JSON sub-document; nil writes the absent marker.
func (w *payloadWriter) doc(present bool, v any) error {
	if !present {
		w.b = append(w.b, 0)
		return nil
	}
	body, err := json.Marshal(v)
	if err != nil {
		return err
	}
	w.b = append(w.b, 1)
	w.str(string(body))
	return nil
}

type payloadReader struct {
	b   []byte
	err error
}

func (r *payloadReader) fail() {
	if r.err == nil {
		r.err = errPayloadFormat
	}
}

func (r *payloadReader) str() string {
	n, k := binary.Uvarint(r.b)
	if k <= 0 || n > uint64(len(r.b)-k) {
		r.fail()
		return ""
	}
	s := string(r.b[k : k+int(n)])
	r.b = r.b[k+int(n):]
	return s
}

func (r *payloadReader) i64() int64 {
	v, k := binary.Varint(r.b)
	if k <= 0 {
		r.fail()
		return 0
	}
	r.b = r.b[k:]
	return v
}

func (r *payloadReader) dec() dnum.Dec {
	if r.err != nil {
		return dnum.Dec{}
	}
	d, rest, err := dnum.ReadCanonical(r.b)
	if err != nil {
		r.fail()
		return dnum.Dec{}
	}
	r.b = rest
	return d
}

func (r *payloadReader) flag() bool {
	if len(r.b) == 0 || r.b[0] > 1 {
		r.fail()
		return false
	}
	v := r.b[0] == 1
	r.b = r.b[1:]
	return v
}

// count reads an element count bounded by the remaining bytes (every element takes at least one).
func (r *payloadReader) count() int {
	n, k := binary.Uvarint(r.b)
	if k <= 0 || n > uint64(len(r.b)-k) {
		r.fail()
		return 0
	}
	r.b = r.b[k:]
	return int(n)
}

// doc reads an optional JSON sub-document into v and reports whether it was present.
func (r *payloadReader) doc(v any) bool {
	if !r.flag() {
		return false
	}
	body := r.str()
	if r.err == nil {
		if err := json.Unmarshal([]byte(body), v); err != nil {
			r.err = err
		}
	}
	return r.err == nil
}

func (w *payloadWriter) instrument(i ledger.Instrument) error {
	w.str(i.ID)
	w.str(i.Version)
	w.str(i.Valuation)
	if err := w.doc(i.Option != nil, i.Option); err != nil {
		return err
	}
	if err := w.doc(i.Bond != nil, i.Bond); err != nil {
		return err
	}
	w.str(i.SettlementCurrency)
	w.dec(i.QuantityStep)
	w.dec(i.ContractSize)
	w.dec(i.PriceTick)
	w.i64(int64(i.MoneyScale))
	w.i64(i.MinSteps)
	w.dec(i.MinNotional)
	w.i64(i.ExpiryMS)
	w.str(i.Calendar)
	return nil
}

func (r *payloadReader) instrument() (i ledger.Instrument) {
	i.ID, i.Version, i.Valuation = r.str(), r.str(), r.str()
	var option ledger.EuropeanOption
	if r.doc(&option) {
		i.Option = &option
	}
	var bond ledger.BondTerms
	if r.doc(&bond) {
		i.Bond = &bond
	}
	i.SettlementCurrency = r.str()
	i.QuantityStep, i.ContractSize, i.PriceTick = r.dec(), r.dec(), r.dec()
	i.MoneyScale = int32(r.i64())
	i.MinSteps = r.i64()
	i.MinNotional = r.dec()
	i.ExpiryMS = r.i64()
	i.Calendar = r.str()
	return i
}

// encodeOrderIntent is the compact form of a frozen order definition.
func encodeOrderIntent(o ledger.OrderIntent) (string, error) {
	w := payloadWriter{b: make([]byte, 0, 256)}
	w.b = append(w.b, payloadBinary, tagOrder)
	w.str(o.ID)
	w.str(o.PlanID)
	if err := w.instrument(o.Instrument); err != nil {
		return "", err
	}
	w.str(string(o.Side))
	w.i64(o.Steps)
	w.dec(o.Limit)
	w.flag(o.PostOnly)
	w.dec(o.Observation.Price)
	w.dec(o.Observation.Bid)
	w.dec(o.Observation.Ask)
	w.i64(o.Observation.AtMS)
	w.i64(o.Observation.ValidUntilMS)
	w.i64(o.Observation.Bar)
	w.flag(o.ReduceOnly)
	w.i64(int64(o.Offset))
	w.b = binary.AppendUvarint(w.b, uint64(len(o.RequiresFilled)))
	for _, id := range o.RequiresFilled {
		w.str(id)
	}
	if err := w.doc(o.Risk != nil, o.Risk); err != nil {
		return "", err
	}
	w.b = binary.AppendUvarint(w.b, uint64(len(o.Allocations)))
	for _, a := range o.Allocations {
		w.str(a.ID)
		w.str(string(a.IntentID))
		w.str(string(a.Strategy))
		w.str(string(a.Lot))
		w.str(string(a.Side))
		w.str(string(a.Kind))
		w.i64(a.Steps)
	}
	if err := w.doc(o.Conditional != nil, o.Conditional); err != nil {
		return "", err
	}
	return string(w.b), nil
}

// decodeOrderIntent reads a frozen order definition in either form.
func decodeOrderIntent(p string) (o ledger.OrderIntent, err error) {
	if !isBinaryPayload(p) {
		err = json.Unmarshal([]byte(p), &o)
		return o, err
	}
	if p[1] != tagOrder {
		return o, errPayloadFormat
	}
	r := payloadReader{b: []byte(p[2:])}
	o.ID, o.PlanID = r.str(), r.str()
	o.Instrument = r.instrument()
	o.Side = ledger.OrderSide(r.str())
	o.Steps = r.i64()
	o.Limit = r.dec()
	o.PostOnly = r.flag()
	o.Observation.Price, o.Observation.Bid, o.Observation.Ask = r.dec(), r.dec(), r.dec()
	o.Observation.AtMS, o.Observation.ValidUntilMS, o.Observation.Bar = r.i64(), r.i64(), r.i64()
	o.ReduceOnly = r.flag()
	o.Offset = rule.Offset(r.i64())
	if n := r.count(); n > 0 {
		o.RequiresFilled = make([]string, n)
		for i := range o.RequiresFilled {
			o.RequiresFilled[i] = r.str()
		}
	}
	var risk ledger.PortfolioRisk
	if r.doc(&risk) {
		o.Risk = &risk
	}
	if n := r.count(); n > 0 {
		o.Allocations = make([]ledger.FillAllocation, n)
		for i := range o.Allocations {
			a := &o.Allocations[i]
			a.ID, a.IntentID, a.Strategy = r.str(), ledger.VirtualIntentID(r.str()), ledger.StrategyID(r.str())
			a.Lot, a.Side, a.Kind = ledger.VirtualLotID(r.str()), ledger.OrderSide(r.str()), ledger.IntentKind(r.str())
			a.Steps = r.i64()
		}
	}
	var conditional ledger.ConditionalOrder
	if r.doc(&conditional) {
		o.Conditional = &conditional
	}
	if r.err == nil && len(r.b) != 0 {
		r.fail()
	}
	return o, r.err
}

// encodeFillReport is the compact form of an ExchangeFill event payload.
func encodeFillReport(f ledger.FillReport) string {
	w := payloadWriter{b: make([]byte, 0, 96)}
	w.b = append(w.b, payloadBinary, tagFill)
	w.str(f.EventID)
	w.str(f.OrderID)
	w.i64(f.Steps)
	w.dec(f.Fee)
	w.dec(f.Price)
	w.dec(f.Cost)
	w.flag(f.Cumulative)
	w.flag(f.AuthoritativeSnapshot)
	w.i64(f.AtMS)
	w.i64(int64(f.Offset))
	w.flag(f.Fees != nil)
	if f.Fees != nil {
		w.str(f.Fees.Currency)
		w.dec(f.Fees.Total)
		w.dec(f.Fees.Commission)
		w.dec(f.Fees.Tax)
		w.dec(f.Fees.Transfer)
		w.dec(f.Fees.Exchange)
		w.dec(f.Fees.Other)
	}
	w.dec(f.Accrued)
	// appended only when set, so that payloads without it stay byte identical
	if offCash := f.OffCash(); !offCash.IsZero() {
		w.dec(offCash)
	}
	return string(w.b)
}

// decodeFillReport reads an ExchangeFill payload in either form.
func decodeFillReport(p string) (f ledger.FillReport, err error) {
	if !isBinaryPayload(p) {
		err = json.Unmarshal([]byte(p), &f)
		return f, err
	}
	if p[1] != tagFill {
		return f, errPayloadFormat
	}
	r := payloadReader{b: []byte(p[2:])}
	f.EventID, f.OrderID = r.str(), r.str()
	f.Steps = r.i64()
	f.Fee, f.Price, f.Cost = r.dec(), r.dec(), r.dec()
	f.Cumulative, f.AuthoritativeSnapshot = r.flag(), r.flag()
	f.AtMS = r.i64()
	f.Offset = rule.Offset(r.i64())
	if r.flag() {
		fees := ledger.FeeBreakdown{Currency: r.str()}
		fees.Total, fees.Commission, fees.Tax = r.dec(), r.dec(), r.dec()
		fees.Transfer, fees.Exchange, fees.Other = r.dec(), r.dec(), r.dec()
		f.Fees = &fees
	}
	f.Accrued = r.dec()
	if r.err == nil && len(r.b) != 0 {
		f.FeeOffCash = ledger.OffCashFee(r.dec())
	}
	if r.err == nil && len(r.b) != 0 {
		r.fail()
	}
	return f, r.err
}

// encodeOrderState is the compact form of an OrderState event payload. The allocation list and the filled map
// carry a presence count (0 absent, n+1 for n entries) so a decoded event renders the same JSON as the one that
// was encoded; filled entries are written in key order, which makes the bytes canonical (the event identity is
// their hash).
func encodeOrderState(e OrderStateEvent) string {
	w := payloadWriter{b: make([]byte, 0, 128)}
	w.b = append(w.b, payloadBinary, tagState)
	w.str(e.OrderID)
	w.str(e.ExchangeID)
	w.str(e.ClientID)
	w.str(string(e.State))
	if e.Allocations == nil {
		w.b = binary.AppendUvarint(w.b, 0)
	} else {
		w.b = binary.AppendUvarint(w.b, uint64(len(e.Allocations))+1)
	}
	for _, a := range e.Allocations {
		w.str(a.ID)
		w.str(string(a.IntentID))
		w.str(string(a.Strategy))
		w.str(string(a.Lot))
		w.str(string(a.Side))
		w.str(string(a.Kind))
		w.i64(a.Steps)
	}
	if e.AllocationFilled == nil {
		w.b = binary.AppendUvarint(w.b, 0)
	} else {
		w.b = binary.AppendUvarint(w.b, uint64(len(e.AllocationFilled))+1)
		// one allocation (the common case) needs no sort; more are ordered by key
		if len(e.AllocationFilled) == 1 {
			for id, n := range e.AllocationFilled {
				w.str(id)
				w.i64(n)
			}
		} else {
			keys := make([]string, 0, len(e.AllocationFilled))
			for id := range e.AllocationFilled {
				keys = append(keys, id)
			}
			sort.Strings(keys)
			for _, id := range keys {
				w.str(id)
				w.i64(e.AllocationFilled[id])
			}
		}
	}
	w.i64(e.FilledSteps)
	w.i64(e.Attempt)
	w.b = binary.AppendUvarint(w.b, e.Generation)
	return string(w.b)
}

// decodeOrderState reads an OrderState payload in either form.
func decodeOrderState(p string) (e OrderStateEvent, err error) {
	if !isBinaryPayload(p) {
		err = json.Unmarshal([]byte(p), &e)
		return e, err
	}
	if p[1] != tagState {
		return e, errPayloadFormat
	}
	r := payloadReader{b: []byte(p[2:])}
	e.OrderID, e.ExchangeID, e.ClientID = r.str(), r.str(), r.str()
	e.State = ledger.RealOrderState(r.str())
	if n := r.count(); n > 0 {
		e.Allocations = make([]ledger.FillAllocation, n-1)
		for i := range e.Allocations {
			a := &e.Allocations[i]
			a.ID, a.IntentID, a.Strategy = r.str(), ledger.VirtualIntentID(r.str()), ledger.StrategyID(r.str())
			a.Lot, a.Side, a.Kind = ledger.VirtualLotID(r.str()), ledger.OrderSide(r.str()), ledger.IntentKind(r.str())
			a.Steps = r.i64()
		}
	}
	if n := r.count(); n > 0 {
		e.AllocationFilled = make(map[string]int64, n-1)
		for i := 0; i < n-1; i++ {
			id := r.str()
			e.AllocationFilled[id] = r.i64()
		}
	}
	e.FilledSteps, e.Attempt = r.i64(), r.i64()
	if g, k := binary.Uvarint(r.b); k > 0 {
		e.Generation, r.b = g, r.b[k:]
	} else {
		r.fail()
	}
	if r.err == nil && len(r.b) != 0 {
		r.fail()
	}
	return e, r.err
}

// EventJSON is the public JSON form of a stored event payload: JSON passes through, the compact ExchangeFill and
// OrderState forms are rendered as the document the JSON encoding of the same value would hold. Readers of
// committed events (projections, archives, the order lifecycle) call it, so the storage encoding stays an
// internal detail.
func EventJSON(kind string, payload []byte) ([]byte, error) {
	if len(payload) < 2 || payload[0] != payloadBinary {
		return payload, nil
	}
	switch kind {
	case "ExchangeFill":
		report, err := decodeFillReport(string(payload))
		if err != nil {
			return nil, err
		}
		return json.Marshal(report)
	case "OrderState":
		state, err := decodeOrderState(string(payload))
		if err != nil {
			return nil, err
		}
		return json.Marshal(state)
	}
	return nil, fmt.Errorf("execution: unexpected binary payload for event kind %s", kind)
}

// sameEventPayload is the idempotency comparison of an event replay with the stored event: exact bytes (the
// compact forms are canonical), or, when the encodings differ (a JSON event of an older store or the memory
// store against the compact form), the same value in canonical bytes. Everything else compares as text.
func sameEventPayload(kind, stored, incoming string) bool {
	if stored == incoming {
		return true
	}
	if isBinaryPayload(stored) == isBinaryPayload(incoming) {
		return false
	}
	switch kind {
	case "ExchangeFill":
		a, errA := decodeFillReport(stored)
		b, errB := decodeFillReport(incoming)
		return errA == nil && errB == nil && encodeFillReport(a) == encodeFillReport(b)
	case "OrderState":
		a, errA := decodeOrderState(stored)
		b, errB := decodeOrderState(incoming)
		return errA == nil && errB == nil && encodeOrderState(a) == encodeOrderState(b)
	}
	return false
}

// sameOrderDefinition compares a stored frozen order definition with a replayed one.
func sameOrderDefinition(stored, incoming string) bool {
	if stored == incoming {
		return true
	}
	if isBinaryPayload(stored) == isBinaryPayload(incoming) {
		return false
	}
	a, errA := decodeOrderIntent(stored)
	b, errB := decodeOrderIntent(incoming)
	if errA != nil || errB != nil {
		return false
	}
	x, errX := encodeOrderIntent(a)
	y, errY := encodeOrderIntent(b)
	return errX == nil && errY == nil && x == y
}
