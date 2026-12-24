package advice

import (
	"math"
	"strings"
	"testing"
	"time"
)

// answer builds a raw answer with valid confidence and reason.
func answer(fields string) []byte {
	if fields != "" {
		fields = "," + fields
	}
	return []byte(`{"confidence":0.7,"reason":"r"` + fields + `}`)
}

func TestValidate(t *testing.T) {
	long := Bounds{Side: SideLong, RefPrice: 100, HasStop: true, StopPrice: 90}
	short := Bounds{Side: SideShort, RefPrice: 100, HasStop: true, StopPrice: 110}
	bare := Bounds{Side: SideLong, RefPrice: 100, NoStop: true}
	free := Bounds{NoStop: true}
	prop := Bounds{RefPrice: 100, MinStopDist: 0.01, MaxStopDist: 0.05}
	posture := func(action, l, s, ratio string) string {
		return `"action":"` + action + `","allow_long":` + l + `,"allow_short":` + s + `,"ratio":` + ratio
	}
	full := func(ratio float64) Verdict {
		return Verdict{Kind: KindPosture, Allow: true, Ratio: ratio, AllowLong: true, AllowShort: true}
	}
	cases := []struct {
		name   string
		kind   Kind
		fields string
		b      Bounds
		want   *Verdict // nil = rejected
	}{
		{"normal", KindPosture, posture("normal", "true", "true", "1"), Bounds{}, ptr(full(1))},
		{"reduce", KindPosture, posture("reduce", "true", "true", "0.5"), Bounds{}, ptr(full(0.5))},
		{"reduce to zero", KindPosture, posture("reduce", "true", "true", "0"), Bounds{}, &Verdict{Kind: KindPosture, AllowLong: true, AllowShort: true}},
		{"long only", KindPosture, posture("long_only", "true", "false", "1"), Bounds{}, &Verdict{Kind: KindPosture, Allow: true, Ratio: 1, AllowLong: true}},
		{"short only", KindPosture, posture("short_only", "false", "true", "1"), Bounds{}, &Verdict{Kind: KindPosture, Allow: true, Ratio: 1, AllowShort: true}},
		{"no new", KindPosture, posture("no_new", "false", "false", "0"), Bounds{}, &Verdict{Kind: KindPosture}},
		{"ratio above 1", KindPosture, posture("normal", "true", "true", "1.01"), Bounds{}, nil},
		{"ratio negative", KindPosture, posture("reduce", "true", "true", "-0.1"), Bounds{}, nil},
		{"ratio huge", KindPosture, posture("normal", "true", "true", "1e999"), Bounds{}, nil},
		{"ratio string", KindPosture, posture("normal", "true", "true", `"1"`), Bounds{}, nil},
		{"ratio missing", KindPosture, `"action":"normal","allow_long":true,"allow_short":true`, Bounds{}, nil},
		{"flags missing", KindPosture, `"action":"normal","ratio":1`, Bounds{}, nil},
		{"normal blocks long", KindPosture, posture("normal", "false", "true", "1"), Bounds{}, nil},
		{"reduce blocks short", KindPosture, posture("reduce", "true", "false", "1"), Bounds{}, nil},
		{"long only allows short", KindPosture, posture("long_only", "true", "true", "1"), Bounds{}, nil},
		{"short only allows long", KindPosture, posture("short_only", "true", "true", "1"), Bounds{}, nil},
		{"no new allows long", KindPosture, posture("no_new", "true", "false", "0"), Bounds{}, nil},
		{"posture stop", KindPosture, posture("normal", "true", "true", "1") + `,"stop_price":95`, Bounds{}, nil},
		{"posture foreign action", KindPosture, `"action":"exit"`, Bounds{}, nil},

		{"accept", KindEntry, `"action":"accept","ratio":null,"stop_price":null,"allow_long":null`, long, &Verdict{Kind: KindEntry, Allow: true, Ratio: 1}},
		{"accept without bounds", KindEntry, `"action":"accept"`, free, &Verdict{Kind: KindEntry, Allow: true, Ratio: 1}},
		{"accept closer stop", KindEntry, `"action":"accept","stop_price":95`, long, &Verdict{Kind: KindEntry, Allow: true, Ratio: 1, StopPrice: 95}},
		{"accept same stop", KindEntry, `"action":"accept","stop_price":90`, long, &Verdict{Kind: KindEntry, Allow: true, Ratio: 1, StopPrice: 90}},
		{"accept new stop", KindEntry, `"action":"accept","stop_price":50`, bare, &Verdict{Kind: KindEntry, Allow: true, Ratio: 1, StopPrice: 50}},
		{"reduce entry", KindEntry, `"action":"reduce","ratio":0.25`, long, &Verdict{Kind: KindEntry, Allow: true, Ratio: 0.25}},
		{"reduce ratio 1", KindEntry, `"action":"reduce","ratio":1`, long, &Verdict{Kind: KindEntry, Allow: true, Ratio: 1}},
		{"short closer stop", KindEntry, `"action":"reduce","ratio":0.5,"stop_price":105`, short, &Verdict{Kind: KindEntry, Allow: true, Ratio: 0.5, StopPrice: 105}},
		{"skip", KindEntry, `"action":"skip"`, long, &Verdict{}},
		{"accept with ratio", KindEntry, `"action":"accept","ratio":1`, long, nil},
		{"reduce without ratio", KindEntry, `"action":"reduce"`, long, nil},
		{"reduce ratio 0", KindEntry, `"action":"reduce","ratio":0`, long, nil},
		{"reduce ratio 2", KindEntry, `"action":"reduce","ratio":2`, long, nil},
		{"skip with ratio", KindEntry, `"action":"skip","ratio":0.5`, long, nil},
		{"skip with stop", KindEntry, `"action":"skip","stop_price":95`, long, nil},
		{"farther stop", KindEntry, `"action":"accept","stop_price":89`, long, nil},
		{"farther short stop", KindEntry, `"action":"accept","stop_price":111`, short, nil},
		{"wrong side", KindEntry, `"action":"accept","stop_price":101`, long, nil},
		{"wrong short side", KindEntry, `"action":"accept","stop_price":99`, short, nil},
		{"stop at price", KindEntry, `"action":"accept","stop_price":100`, long, nil},
		{"stop zero", KindEntry, `"action":"accept","stop_price":0`, bare, nil},
		{"stop without side", KindEntry, `"action":"accept","stop_price":95`, Bounds{RefPrice: 100}, nil},
		{"stop without price", KindEntry, `"action":"accept","stop_price":95`, Bounds{Side: SideLong}, nil},
		{"NaN existing stop", KindEntry, `"action":"accept","stop_price":95`, Bounds{Side: SideLong, RefPrice: 100, HasStop: true, StopPrice: math.NaN()}, nil},
		{"entry flags", KindEntry, `"action":"accept","allow_long":true`, long, nil},

		{"hold", KindExit, `"action":"hold"`, long, &Verdict{}},
		{"exit", KindExit, `"action":"exit"`, long, &Verdict{Kind: KindExit, Allow: true, Ratio: 1}},
		{"exit reduce", KindExit, `"action":"reduce","ratio":0.5`, long, &Verdict{Kind: KindExit, Allow: true, Ratio: 0.5}},
		{"tighten", KindExit, `"action":"tighten_stop","stop_price":95`, long, &Verdict{Kind: KindExit, Allow: true, StopPrice: 95}},
		{"tighten short", KindExit, `"action":"tighten_stop","stop_price":105`, short, &Verdict{Kind: KindExit, Allow: true, StopPrice: 105}},
		{"tighten adds stop", KindExit, `"action":"tighten_stop","stop_price":80`, bare, &Verdict{Kind: KindExit, Allow: true, StopPrice: 80}},
		{"tighten same", KindExit, `"action":"tighten_stop","stop_price":90`, long, nil},
		{"tighten farther", KindExit, `"action":"tighten_stop","stop_price":85`, long, nil},
		{"tighten wrong side", KindExit, `"action":"tighten_stop","stop_price":101`, long, nil},
		{"tighten without stop", KindExit, `"action":"tighten_stop"`, long, nil},
		{"exit reduce without ratio", KindExit, `"action":"reduce"`, long, nil},
		{"exit reduce ratio 0", KindExit, `"action":"reduce","ratio":0`, long, nil},
		{"exit with ratio", KindExit, `"action":"exit","ratio":0.5`, long, nil},
		{"hold with stop", KindExit, `"action":"hold","stop_price":95`, long, nil},
		{"reduce with stop", KindExit, `"action":"reduce","ratio":0.5,"stop_price":95`, long, nil},
		{"exit foreign action", KindExit, `"action":"accept"`, long, nil},

		{"propose long", KindPropose, `"action":"long","ratio":1,"stop_price":95`, prop, &Verdict{Kind: KindPropose, Allow: true, Ratio: 1, StopPrice: 95, Side: SideLong, AllowLong: true}},
		{"propose short", KindPropose, `"action":"short","ratio":0.2,"stop_price":105`, prop, &Verdict{Kind: KindPropose, Allow: true, Ratio: 0.2, StopPrice: 105, Side: SideShort, AllowShort: true}},
		{"propose none", KindPropose, `"action":"none","ratio":null,"stop_price":null`, prop, &Verdict{}},
		{"none with ratio", KindPropose, `"action":"none","ratio":0.5`, prop, nil},
		{"propose without stop", KindPropose, `"action":"long","ratio":0.5`, prop, nil},
		{"propose without ratio", KindPropose, `"action":"long","stop_price":95`, prop, nil},
		{"propose ratio 0", KindPropose, `"action":"long","ratio":0,"stop_price":95`, prop, nil},
		{"propose ratio 2", KindPropose, `"action":"long","ratio":2,"stop_price":95`, prop, nil},
		{"propose stop too far", KindPropose, `"action":"long","ratio":1,"stop_price":94.9`, prop, nil},
		{"propose short too far", KindPropose, `"action":"short","ratio":1,"stop_price":105.1`, prop, nil},
		{"propose wrong side", KindPropose, `"action":"long","ratio":1,"stop_price":101`, prop, nil},
		{"propose no max distance", KindPropose, `"action":"long","ratio":1,"stop_price":99`, Bounds{RefPrice: 100}, nil},
		{"propose distance 1", KindPropose, `"action":"long","ratio":1,"stop_price":99`, Bounds{RefPrice: 100, MinStopDist: 0.01, MaxStopDist: 1}, nil},
		{"propose without price", KindPropose, `"action":"long","ratio":1,"stop_price":99`, Bounds{MinStopDist: 0.01, MaxStopDist: 0.1}, nil},
		{"propose blocked side", KindPropose, `"action":"short","ratio":1,"stop_price":101`, Bounds{Side: SideLong, RefPrice: 100, MinStopDist: 0.001, MaxStopDist: 0.1}, nil},
		{"propose too close", KindPropose, `"action":"long","ratio":1,"stop_price":99.5`, prop, nil},
		{"propose at minimum", KindPropose, `"action":"long","ratio":1,"stop_price":99`, prop, &Verdict{Kind: KindPropose, Allow: true, Ratio: 1, StopPrice: 99, Side: SideLong, AllowLong: true}},
		{"propose no min distance", KindPropose, `"action":"long","ratio":1,"stop_price":97`, Bounds{RefPrice: 100, MaxStopDist: 0.1}, nil},
		{"unfilled stop price", KindExit, `"action":"hold"`, Bounds{Side: SideLong, RefPrice: 100, HasStop: true}, nil},
		{"stop without has_stop", KindExit, `"action":"tighten_stop","stop_price":50`, Bounds{Side: SideLong, RefPrice: 100, StopPrice: 90}, nil},
		{"entry stop without has_stop", KindEntry, `"action":"accept"`, Bounds{Side: SideLong, RefPrice: 100, StopPrice: 90}, nil},
		{"propose leverage", KindPropose, `"action":"long","ratio":1,"stop_price":99,"leverage":10`, prop, nil},

		{"unknown kind", Kind("x"), `"action":"accept"`, long, nil},
	}
	for _, c := range cases {
		_, v, err := Validate(c.kind, answer(c.fields), c.b)
		switch {
		case c.want == nil && (err == nil || v != Verdict{}):
			t.Errorf("%s: want rejection with a zero verdict, got %+v %v", c.name, v, err)
		case c.want != nil && (err != nil || v != *c.want):
			t.Errorf("%s: got %+v %v, want %+v", c.name, v, err, *c.want)
		}
	}
}

func ptr[T any](v T) *T { return &v }

func TestValidateForm(t *testing.T) {
	ok := `{"action":"accept","confidence":1,"reason":"` + strings.Repeat("理", 300) + `"}`
	if a, _, err := Validate(KindEntry, []byte(ok), Bounds{NoStop: true}); err != nil || a.Confidence != 1 {
		t.Fatalf("300 characters: %v", err)
	}
	for name, raw := range map[string]string{
		"empty": "", "array": `[]`, "text": `accept`, "fenced": "```json\n{}\n```",
		"trailing":        `{"action":"accept","confidence":1,"reason":""} {}`,
		"truncated":       `{"action":"accept","confidence":1,"reason":""`,
		"duplicate":       `{"action":"skip","action":"accept","confidence":1,"reason":""}`,
		"case":            `{"Action":"accept","confidence":1,"reason":""}`,
		"nested":          `{"action":"accept","confidence":1,"reason":"","x":{}}`,
		"no confidence":   `{"action":"accept","reason":""}`,
		"no reason":       `{"action":"accept","confidence":1}`,
		"no action":       `{"confidence":1,"reason":""}`,
		"confidence":      `{"action":"accept","confidence":1.5,"reason":""}`,
		"long reason":     `{"action":"accept","confidence":1,"reason":"` + strings.Repeat("a", 301) + `"}`,
		"control reason":  `{"action":"accept","confidence":1,"reason":"a\u001b[2J"}`,
		"bidi reason":     `{"action":"accept","confidence":1,"reason":"a\u202eb"}`,
		"invalid utf8":    "{\"action\":\"accept\",\"confidence\":1,\"reason\":\"\xff\"}",
		"oversize answer": `{"action":"accept","confidence":1,"reason":""}` + strings.Repeat(" ", maxAnswerBytes),
	} {
		if _, v, err := Validate(KindEntry, []byte(raw), Bounds{NoStop: true}); err == nil || v != (Verdict{}) {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestStopDeclaration(t *testing.T) {
	const has, none = true, true
	for _, c := range []struct {
		has, no bool
		price   float64
		review  bool // accepted for reviews
		propose bool // accepted for proposals
	}{
		{false, false, 0, false, true},
		{false, false, 90, false, false},
		{has, false, 90, true, false},
		{has, false, 0, false, false},
		{has, false, 101, false, false}, // wrong side of the price
		{has, false, 100, false, false},
		{has, false, math.NaN(), false, false},
		{false, none, 0, true, false},
		{false, none, 90, false, false},
		{has, none, 90, false, false},
		{has, none, 0, false, false},
	} {
		b := Bounds{Side: SideLong, RefPrice: 100, HasStop: c.has, NoStop: c.no, StopPrice: c.price}
		for kind, action := range map[Kind]string{KindEntry: "skip", KindExit: "hold"} {
			if _, _, err := Validate(kind, answer(`"action":"`+action+`"`), b); (err == nil) != c.review {
				t.Errorf("%s %+v: %v", kind, b, err)
			}
		}
		b.MinStopDist, b.MaxStopDist = 0.01, 0.1
		for _, fields := range []string{`"action":"none"`, `"action":"long","ratio":1,"stop_price":95`} {
			if _, _, err := Validate(KindPropose, answer(fields), b); (err == nil) != c.propose {
				t.Errorf("proposal %+v: %v", b, err)
			}
		}
	}
}

func TestReasonLayout(t *testing.T) {
	b := Bounds{NoStop: true}
	a, _, err := Validate(KindEntry, []byte(`{"action":"skip","confidence":1,"reason":"a\r\n\n\tb\tc"}`), b)
	if err != nil || a.Reason != "a b c" {
		t.Fatalf("%q %v", a.Reason, err)
	}
	long := strings.Repeat("a", 298) + `\n\n\n\nb`
	if a, _, err = Validate(KindEntry, []byte(`{"action":"skip","confidence":1,"reason":"`+long+`"}`), b); err != nil || len(a.Reason) != 300 {
		t.Fatalf("length is checked after normalising: %d %v", len(a.Reason), err)
	}
	for _, bad := range []string{`\u2028`, `\u2029`, `\u200b`, `\udb40\udc41`, `\u001b`, `\u0085`, `\u000b`, `\u000c`} {
		if _, _, err := Validate(KindEntry, []byte(`{"action":"skip","confidence":1,"reason":"a`+bad+`b"}`), b); err == nil {
			t.Error("accepted", bad)
		}
	}
	s, c := openTestStore(t, ""), newClock()
	e := testEngine(t, testOptions(s, c, replying(`{"action":"skip","confidence":1,"reason":"x\nERROR forged"}`)))
	rec, _ := ask(e, c, entryPoint, time.Minute)
	if rec.Status != StatusOK || rec.Reason != "x ERROR forged" || stored(t, s, rec.ID).Reason != rec.Reason {
		t.Fatalf("%s %q", rec.Status, rec.Reason)
	}
}

// Whatever the model sends, a verdict never enlarges anything and never moves a stop away.
func FuzzValidate(f *testing.F) {
	for _, s := range []string{
		`"action":"normal","allow_long":true,"allow_short":true,"ratio":1`,
		`"action":"reduce","ratio":0.5,"stop_price":95`,
		`"action":"tighten_stop","stop_price":105`,
		`"action":"long","ratio":1,"stop_price":99`,
		`"action":"exit"`,
	} {
		for k := range 4 {
			f.Add(k, answer(s), SideLong, 100.0, 90.0, 0.05)
			f.Add(k, answer(s), SideShort, 100.0, 0.0, 0.5)
		}
	}
	kinds := []Kind{KindPosture, KindEntry, KindExit, KindPropose}
	f.Fuzz(func(t *testing.T, k int, raw []byte, side string, ref, stop, dist float64) {
		kind := kinds[uint(k)%4]
		b := Bounds{Side: side, RefPrice: ref, HasStop: stop != 0, NoStop: stop == 0, StopPrice: stop, MinStopDist: dist / 10, MaxStopDist: dist}
		if kind == KindPropose {
			b.HasStop, b.NoStop, b.StopPrice = false, false, 0
		}
		_, v, err := Validate(kind, raw, b)
		if err != nil && v != (Verdict{}) {
			t.Fatalf("rejected answer with verdict %+v", v)
		}
		if !(v.Ratio >= 0 && v.Ratio <= 1) {
			t.Fatalf("ratio %v", v.Ratio)
		}
		if v.StopPrice == 0 {
			if kind == KindPropose && v.Allow {
				t.Fatal("proposal without a stop")
			}
			return
		}
		dir := b.Side
		if kind == KindPropose {
			dir = v.Side
			if math.Abs(v.StopPrice-ref) > dist*ref || math.Abs(v.StopPrice-ref) < dist/10*ref || (side != "" && side != dir) {
				t.Fatalf("proposal outside bounds: %+v %+v", v, b)
			}
		}
		switch dir {
		case SideLong:
			if !(v.StopPrice < ref) || kind != KindPropose && !(v.StopPrice >= stop) {
				t.Fatalf("long stop loosened or crossed: %+v %+v", v, b)
			}
		case SideShort:
			if !(v.StopPrice > ref) || kind != KindPropose && stop != 0 && !(v.StopPrice <= stop) {
				t.Fatalf("short stop loosened or crossed: %+v %+v", v, b)
			}
		default:
			t.Fatalf("stop without a side: %+v %+v", v, b)
		}
	})
}
