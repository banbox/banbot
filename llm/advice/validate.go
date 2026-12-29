package advice

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Answer is the union over all kinds; each kind admits only its own actions and fields.
type Answer struct {
	Action     string   `json:"action"`
	AllowLong  *bool    `json:"allow_long,omitempty"`
	AllowShort *bool    `json:"allow_short,omitempty"`
	Ratio      *float64 `json:"ratio,omitempty"`
	StopPrice  *float64 `json:"stop_price,omitempty"`
	Confidence float64  `json:"confidence"` // [0,1]
	Reason     string   `json:"reason"`     // one line of at most 300 characters, untrusted
}

// Bounds are the limits code sets for one decision. The model can only stay inside them.
type Bounds struct {
	// Side is the direction of the entry or position under review. For an entry proposal it restricts the
	// direction the model may pick; "" allows both.
	Side     string  `json:"side,omitempty"`
	RefPrice float64 `json:"ref_price,omitempty"` // current price
	// Reviews set exactly one of HasStop, with the existing stop in StopPrice on the losing side of RefPrice,
	// and NoStop, with StopPrice 0. Setting neither or both is an input error, as is setting any of the three
	// for an entry proposal.
	HasStop   bool    `json:"has_stop"`
	NoStop    bool    `json:"no_stop"`
	StopPrice float64 `json:"stop_price,omitempty"`
	// MinStopDist and MaxStopDist bound the distance of a proposed stop from RefPrice as a fraction of
	// RefPrice, 0 < min <= max < 1. Only entry proposals use them, and reject every proposal without them.
	MinStopDist float64 `json:"min_stop_dist,omitempty"`
	MaxStopDist float64 `json:"max_stop_dist,omitempty"`
	// MinGap is the least distance of a new stop from RefPrice in a review, as a fraction of RefPrice in [0,1);
	// 0 asks for none. A stop closer than that would be an exit under another name.
	MinGap float64 `json:"min_gap,omitempty"`
}

// Verdict is what code allows after validation. Its zero value means no action: open nothing, close
// nothing, move no stop. Read sizes through EntryScale, CloseFraction and Scale: the meaning of Ratio
// depends on Kind, and those report false whenever there is nothing to size.
//
//	posture         Allow: some direction may still open; AllowLong, AllowShort; Scale.
//	entry_review    Allow: the entry goes ahead with EntryScale times its size; StopPrice tightens the stop.
//	exit_review     Allow: there is something to do; CloseFraction of the position, or StopPrice as new stop.
//	entry_proposal  Allow: open Side with EntryScale times the maximum size and the stop StopPrice.
type Verdict struct {
	Kind       Kind    `json:"kind,omitempty"` // empty in the zero verdict
	Allow      bool    `json:"allow"`
	Ratio      float64 `json:"ratio"`      // [0,1]; use the accessors
	StopPrice  float64 `json:"stop_price"` // 0 = unchanged
	AllowLong  bool    `json:"allow_long"`
	AllowShort bool    `json:"allow_short"`
	Side       string  `json:"side,omitempty"` // entry proposals only
}

// SideOf is the side of a position.
func SideOf(short bool) string {
	if short {
		return SideShort
	}
	return SideLong
}

// usableRatio is Ratio when it is allowed and in (0,1].
func (v Verdict) usableRatio() (float64, bool) {
	if !v.Allow || !(v.Ratio > 0 && v.Ratio <= 1) {
		return 0, false
	}
	return v.Ratio, true
}

// EntryScale returns the factor of an entry review on the entry size, or of a proposal on the maximum size.
// On false the entry must not happen.
func (v Verdict) EntryScale() (float64, bool) {
	if v.Kind != KindEntry && v.Kind != KindPropose {
		return 0, false
	}
	return v.usableRatio()
}

// CloseFraction returns the fraction of the position an exit review closes. On false nothing is closed.
func (v Verdict) CloseFraction() (float64, bool) {
	if v.Kind != KindExit {
		return 0, false
	}
	return v.usableRatio()
}

// Scale returns the factor of a posture on the size of a new position of a side. On false no position of
// that side may be opened.
func (v Verdict) Scale(side string) (float64, bool) {
	if v.Kind != KindPosture || !(side == SideLong && v.AllowLong || side == SideShort && v.AllowShort) {
		return 0, false
	}
	return v.usableRatio()
}

// Looser reports whether v lets a new position of either side be larger than old does.
func (v Verdict) Looser(old Verdict) bool {
	return slices.ContainsFunc([]string{SideLong, SideShort}, func(side string) bool {
		now, _ := v.Scale(side)
		before, _ := old.Scale(side)
		return now > before
	})
}

// sane reports whether the numbers of a verdict are usable at all.
func (v Verdict) sane() bool {
	return v.Ratio >= 0 && v.Ratio <= 1 && finite(v.StopPrice) && v.StopPrice >= 0
}

// intersect returns what both the verdict derived from the answer and the stored one allow. It reports false
// when they cannot belong to the same decision.
func intersect(derived, stored Verdict) (Verdict, bool) {
	if !finite(stored.Ratio) || stored.Ratio < 0 || !finite(stored.StopPrice) || stored.StopPrice < 0 {
		return Verdict{}, false
	}
	if derived == (Verdict{}) || stored == (Verdict{}) {
		return Verdict{}, true
	}
	if derived.Kind != stored.Kind || derived.Side != stored.Side || derived.StopPrice != stored.StopPrice {
		return Verdict{}, false
	}
	v := derived
	v.Allow = derived.Allow && stored.Allow
	v.AllowLong = derived.AllowLong && stored.AllowLong
	v.AllowShort = derived.AllowShort && stored.AllowShort
	v.Ratio = min(derived.Ratio, stored.Ratio)
	return v, true
}

const (
	maxAnswerBytes = 16 << 10
	maxReasonRunes = 300
)

// ErrNoAction is returned by Record.Apply for a record without a usable verdict.
var ErrNoAction = errors.New("advice: the record carries no verdict")

// Apply validates the stored answer against the bounds that hold now and returns what both it and the
// stored verdict allow. Replay must use it instead of Record.Verdict for reviews and proposals: the recorded
// verdict was checked against the stop and price of the recording run, and applying it unchecked could move
// a stop away. A posture ignores the bounds; one combined by Timeline.At stays as narrow as it was.
func (r Record) Apply(b Bounds) (Answer, Verdict, error) {
	if r.Status != StatusOK || r.ResponseTruncated {
		return Answer{}, Verdict{}, ErrNoAction
	}
	a, v, err := Validate(r.Kind, []byte(r.ResponseText), b)
	if err != nil {
		return Answer{}, Verdict{}, err
	}
	v, ok := intersect(v, r.Verdict)
	if !ok {
		return Answer{}, Verdict{}, ErrNoAction
	}
	return a, v, nil
}

// Validate checks the raw model answer of a kind against the bounds. Every rule is hard: a value out of
// range rejects the whole answer, nothing is clamped or repaired. On error both results are zero.
func Validate(kind Kind, raw []byte, b Bounds) (Answer, Verdict, error) {
	a, err := decodeAnswer(raw)
	if err != nil {
		return Answer{}, Verdict{}, fmt.Errorf("advice: %w", err)
	}
	var v Verdict
	if err = checkStopInput(kind, b); err == nil {
		err = checkFields(kind, a)
	}
	if err == nil {
		switch kind {
		case KindPosture:
			v, err = postureVerdict(a)
		case KindEntry:
			v, err = entryVerdict(a, b)
		case KindExit:
			v, err = exitVerdict(a, b)
		case KindPropose:
			v, err = proposeVerdict(a, b)
		}
	}
	if err != nil {
		return Answer{}, Verdict{}, fmt.Errorf("advice: %s: %w", kind, err)
	}
	return a, v, nil
}

// checkStopInput rejects bounds that do not say unambiguously whether there is a stop.
func checkStopInput(kind Kind, b Bounds) error {
	switch kind {
	case KindEntry, KindExit:
		switch {
		case !(b.MinGap >= 0 && b.MinGap < 1):
			return errors.New("bounds: min_gap must be in [0,1)")
		case b.HasStop == b.NoStop:
			return errors.New("bounds: exactly one of has_stop and no_stop is required")
		case b.NoStop && b.StopPrice != 0:
			return errors.New("bounds: no_stop comes with a stop_price")
		case b.HasStop:
			if err := stopBehindPrice(b.Side, b.RefPrice, b.StopPrice); err != nil {
				return fmt.Errorf("bounds: existing stop: %w", err)
			}
		}
	case KindPropose:
		if b.HasStop || b.NoStop || b.StopPrice != 0 {
			return errors.New("bounds: a proposal has no existing stop")
		}
	}
	return nil
}

// decodeAnswer reads exactly one flat JSON object with known, unique, case-sensitive keys.
func decodeAnswer(raw []byte) (a Answer, err error) {
	if len(raw) > maxAnswerBytes || !utf8.Valid(raw) {
		return a, coded(CodeBadJSON, errors.New("answer is too long or not UTF-8"))
	}
	fields, err := flatObject(raw)
	if err != nil {
		return a, err
	}
	hasConfidence, hasReason := false, false
	for name, val := range fields {
		switch name {
		case "action", "reason", "allow_long", "allow_short", "ratio", "stop_price", "confidence":
		default:
			return a, coded(CodeBadField, errors.New("unknown field"))
		}
		if val == nil {
			continue // null counts as absent
		}
		ok := false
		switch name {
		case "action":
			a.Action, ok = val.(string)
		case "reason":
			a.Reason, ok = val.(string)
			hasReason = ok
		case "allow_long", "allow_short":
			var flag bool
			if flag, ok = val.(bool); ok && name == "allow_long" {
				a.AllowLong = &flag
			} else if ok {
				a.AllowShort = &flag
			}
		case "ratio", "stop_price", "confidence":
			var num float64
			if num, ok = finiteNumber(val); !ok {
				break
			}
			switch name {
			case "ratio":
				a.Ratio = &num
			case "stop_price":
				a.StopPrice = &num
			default:
				a.Confidence, hasConfidence = num, true
			}
		}
		if !ok {
			return a, coded(CodeBadField, fmt.Errorf("field %s has the wrong type", name))
		}
	}
	a.Reason = flattenLayout(a.Reason)
	switch {
	case !hasConfidence || a.Confidence < 0 || a.Confidence > 1:
		return a, coded(CodeBadCommon, errors.New("confidence must be in [0,1]"))
	case !hasReason || !plainText(a.Reason):
		return a, coded(CodeBadCommon, fmt.Errorf("reason must be one line of plain text of at most %d characters", maxReasonRunes))
	}
	return a, nil
}

func flatObject(raw []byte) (map[string]any, error) {
	bad := coded(CodeBadJSON, errors.New("answer is not a single flat JSON object"))
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		return nil, bad
	}
	fields := map[string]any{}
	for dec.More() {
		keyTok, err := dec.Token()
		key, ok := keyTok.(string)
		if err != nil || !ok {
			return nil, bad
		}
		if _, dup := fields[key]; dup {
			return nil, coded(CodeBadField, errors.New("duplicate field"))
		}
		val, err := dec.Token()
		if _, nested := val.(json.Delim); err != nil || nested {
			return nil, bad
		}
		fields[key] = val
	}
	if tok, err := dec.Token(); err != nil || tok != json.Delim('}') {
		return nil, bad
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, bad
	}
	return fields, nil
}

func finiteNumber(val any) (float64, bool) {
	n, ok := val.(json.Number)
	if !ok {
		return 0, false
	}
	f, err := strconv.ParseFloat(n.String(), 64)
	return f, err == nil && finite(f)
}

func finite(f float64) bool { return !math.IsNaN(f) && !math.IsInf(f, 0) }

// flattenLayout turns every run of line breaks and tabs into one space.
func flattenLayout(s string) string {
	var b strings.Builder
	inRun := false
	for _, r := range s {
		layout := r == '\n' || r == '\r' || r == '\t'
		switch {
		case !layout:
			b.WriteRune(r)
		case !inRun:
			b.WriteByte(' ')
		}
		inRun = layout
	}
	return b.String()
}

func plainText(s string) bool {
	if utf8.RuneCountInString(s) > maxReasonRunes {
		return false
	}
	return PlainText(s)
}

// PlainText reports whether s is valid text on one line without invisible characters.
func PlainText(s string) bool { return utf8.ValidString(s) && !strings.ContainsFunc(s, invisible) }

// invisible reports line breaks, controls and format or tag characters (text direction, zero width), which would let
// logged text pose as other lines or as other text.
func invisible(r rune) bool {
	return unicode.IsControl(r) || unicode.In(r, unicode.Cf, unicode.Zl, unicode.Zp) || r >= 0xE0000 && r <= 0xE0FFF
}

type need int

const (
	absent need = iota
	required
	optional
)

func (n need) allows(present bool) bool {
	return n == optional || present == (n == required)
}

// actionFields lists which optional fields an action of a kind takes.
func actionFields(kind Kind, action string) (allow, ratio, stop need, known bool) {
	switch kind {
	case KindPosture:
		switch action {
		case "normal", "reduce", "long_only", "short_only", "no_new":
			return required, required, absent, true
		}
	case KindEntry:
		switch action {
		case "accept":
			return absent, absent, optional, true
		case "reduce":
			return absent, required, optional, true
		case "skip":
			return absent, absent, absent, true
		}
	case KindExit:
		switch action {
		case "hold", "exit":
			return absent, absent, absent, true
		case "reduce":
			return absent, required, absent, true
		case "tighten_stop":
			return absent, absent, required, true
		}
	case KindPropose:
		switch action {
		case SideLong, SideShort:
			return absent, required, required, true
		case "none":
			return absent, absent, absent, true
		}
	}
	return absent, absent, absent, false
}

func checkFields(kind Kind, a Answer) error {
	allow, ratio, stop, known := actionFields(kind, a.Action)
	switch {
	case !known:
		return coded(CodeBadAction, errors.New("unknown action"))
	case !allow.allows(a.AllowLong != nil) || !allow.allows(a.AllowShort != nil):
		return coded(CodeExtraField, fmt.Errorf("action %s: allow_long and allow_short are wrong for it", a.Action))
	case !ratio.allows(a.Ratio != nil):
		return coded(fieldCode(ratio, CodeBadRatio), fmt.Errorf("action %s: ratio is missing or not allowed", a.Action))
	case !stop.allows(a.StopPrice != nil):
		return coded(fieldCode(stop, CodeBadStopSide), fmt.Errorf("action %s: stop_price is missing or not allowed", a.Action))
	}
	return nil
}

func postureVerdict(a Answer) (Verdict, error) {
	ratio, long, short := *a.Ratio, *a.AllowLong, *a.AllowShort
	if ratio < 0 || ratio > 1 {
		return Verdict{}, errors.New("ratio must be in [0,1]")
	}
	wantLong := a.Action != "short_only" && a.Action != "no_new"
	wantShort := a.Action != "long_only" && a.Action != "no_new"
	if long != wantLong || short != wantShort {
		return Verdict{}, fmt.Errorf("allow_long and allow_short contradict action %s", a.Action)
	}
	return Verdict{Kind: KindPosture, Allow: (long || short) && ratio > 0, Ratio: ratio, AllowLong: long, AllowShort: short}, nil
}

// partialRatio returns a ratio in (0,1].
func partialRatio(a Answer) (float64, error) {
	if *a.Ratio <= 0 || *a.Ratio > 1 {
		return 0, coded(CodeBadRatio, errors.New("ratio must be in (0,1]"))
	}
	return *a.Ratio, nil
}

// stopBehindPrice checks that a stop sits on the losing side of the current price.
func stopBehindPrice(side string, ref, stop float64) error {
	switch {
	case !finite(ref) || ref <= 0 || !finite(stop) || stop <= 0:
		return coded(CodeBadStopSide, errors.New("stop and reference price must be positive"))
	case side == SideLong && stop < ref, side == SideShort && stop > ref:
		return nil
	}
	return coded(CodeBadStopSide, errors.New("stop is on the wrong side of the price or the side is unknown"))
}

// CheckTighterStop reports why a stop must not replace the one b describes at the price b.RefPrice: it is on the wrong
// side, closer to the price than b.MinGap, or not closer than the existing stop. Applying a review rechecks with it,
// because price and stop may have moved since the answer was validated.
func CheckTighterStop(b Bounds, stop float64) error { return tighterStop(b, stop, true) }

// tighterStop checks a new stop against the existing one. strict requires it to be closer than the existing one.
func tighterStop(b Bounds, stop float64, strict bool) error {
	if err := stopBehindPrice(b.Side, b.RefPrice, stop); err != nil {
		return err
	}
	if (b.NoStop || stop != b.StopPrice) && math.Abs(b.RefPrice-stop) < b.MinGap*b.RefPrice {
		return errors.New("stop is closer to the price than min_gap allows")
	}
	if b.NoStop {
		return nil
	}
	farther := stop < b.StopPrice
	if b.Side == SideShort {
		farther = stop > b.StopPrice
	}
	if farther || strict && stop == b.StopPrice {
		return errors.New("stop is not closer than the existing one")
	}
	return nil
}

func entryVerdict(a Answer, b Bounds) (v Verdict, err error) {
	if a.Action == "skip" {
		return v, nil
	}
	v = Verdict{Kind: KindEntry, Allow: true, Ratio: 1}
	if a.Action == "reduce" {
		if v.Ratio, err = partialRatio(a); err != nil {
			return Verdict{}, err
		}
	}
	if a.StopPrice != nil {
		if err = tighterStop(b, *a.StopPrice, false); err != nil {
			return Verdict{}, err
		}
		v.StopPrice = *a.StopPrice
	}
	return v, nil
}

func exitVerdict(a Answer, b Bounds) (v Verdict, err error) {
	switch a.Action {
	case "exit":
		return Verdict{Kind: KindExit, Allow: true, Ratio: 1}, nil
	case "reduce":
		ratio, err := partialRatio(a)
		if err == nil && ratio == 1 {
			err = errors.New("a reduction of the whole position is an exit, ratio must be below 1")
		}
		if err != nil {
			return Verdict{}, err
		}
		return Verdict{Kind: KindExit, Allow: true, Ratio: ratio}, nil
	case "tighten_stop":
		if err = tighterStop(b, *a.StopPrice, true); err != nil {
			return Verdict{}, err
		}
		return Verdict{Kind: KindExit, Allow: true, StopPrice: *a.StopPrice}, nil
	}
	return Verdict{}, nil // hold
}

func checkStopRange(b Bounds) error {
	if !(b.MinStopDist > 0 && b.MinStopDist <= b.MaxStopDist && b.MaxStopDist < 1) {
		return errors.New("bounds: stop distances need 0 < min <= max < 1")
	}
	return nil
}

// stopDistSlack forgives the float rounding of a stop at exactly a distance limit; anything further out is refused.
const stopDistSlack = 1e-12

func proposeVerdict(a Answer, b Bounds) (Verdict, error) {
	if a.Action == "none" {
		return Verdict{}, nil
	}
	if b.Side != "" && b.Side != a.Action {
		return Verdict{}, coded(CodeBadSide, errors.New("direction is not allowed here"))
	}
	ratio, err := partialRatio(a)
	if err != nil {
		return Verdict{}, err
	}
	stop := *a.StopPrice
	if err = stopBehindPrice(a.Action, b.RefPrice, stop); err != nil {
		return Verdict{}, err
	}
	if err = checkStopRange(b); err != nil {
		return Verdict{}, err
	}
	if dist := math.Abs(b.RefPrice - stop); dist > (b.MaxStopDist+stopDistSlack)*b.RefPrice || dist < (b.MinStopDist-stopDistSlack)*b.RefPrice {
		return Verdict{}, coded(CodeBadStopDistance, errors.New("stop is outside the allowed distance"))
	}
	return Verdict{Kind: KindPropose, Allow: true, Ratio: ratio, StopPrice: stop, Side: a.Action,
		AllowLong: a.Action == SideLong, AllowShort: a.Action == SideShort}, nil
}
