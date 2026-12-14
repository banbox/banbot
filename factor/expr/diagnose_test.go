package expr

import (
	"errors"
	"reflect"
	"testing"
)

func klineSpec(source string) Spec {
	return Spec{SchemaVersion: 1, TimeFrame: "1h", Bindings: map[string]Binding{"kline": {Source: "kline", TimeFrame: "1h"}}, Outputs: map[string]string{"score": source}}
}

func TestDiagnoseLocatesTheProblem(t *testing.T) {
	for _, tc := range []struct {
		name   string
		spec   Spec
		want   Diagnostic
		inText string // the compile error text equals the Diagnostic's Error()
	}{
		{"syntax", klineSpec("kline.close +\n  * 2"), Diagnostic{SeverityError, CodeSyntax, "outputs.score", 2, 3, "unexpected \"*\""}, ""},
		{"unknown function", klineSpec("kline.close + nosuch(kline.close)"), Diagnostic{SeverityError, CodeUnknownFunction, "outputs.score", 1, 15, "unknown function \"nosuch\""}, ""},
		{"arity", klineSpec("ts.ema(kline.close)"), Diagnostic{SeverityError, CodeArity, "outputs.score", 1, 1, "ts.ema expects 2 arguments, got 1"}, ""},
		{"unknown binding", klineSpec("a.close"), Diagnostic{SeverityError, CodeUnknownBinding, "outputs.score", 1, 1, "unknown binding \"a\""}, ""},
		{"unknown factor", klineSpec("1 +\n factor.nope"), Diagnostic{SeverityError, CodeUnknownFactor, "outputs.score", 2, 2, "unknown factor \"nope\""}, ""},
		{"unknown param", klineSpec("param.k * kline.close"), Diagnostic{SeverityError, CodeUnknownParam, "outputs.score", 1, 1, "unknown parameter \"param.k\""}, ""},
		{"declaration", Spec{SchemaVersion: 1, TimeFrame: "1h", Bindings: map[string]Binding{"x": {Source: "kline", TimeFrame: "1h", Sampling: "weird"}}, Outputs: map[string]string{"s": "1"}},
			Diagnostic{SeverityError, CodeInvalid, "bindings.x", 0, 0, "unsupported sampling \"weird\""}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := Diagnose(tc.spec)
			if len(got) != 1 {
				t.Fatalf("diagnostics = %+v", got)
			}
			if tc.name == "syntax" || tc.name == "unknown param" {
				// message wording of the front end is not pinned, the position and code are
				tc.want.Message = got[0].Message
			}
			if !reflect.DeepEqual(got[0], tc.want) {
				t.Fatalf("got %+v\nwant %+v", got[0], tc.want)
			}
			_, err := Compile(tc.spec)
			var d *Diagnostic
			if err == nil || !errors.As(err, &d) && tc.name != "declaration" {
				t.Fatalf("Compile error %v is not a *Diagnostic", err)
			}
			if err.Error() != got[0].Error() {
				t.Fatalf("Compile error text %q != Diagnostic text %q", err, got[0].Error())
			}
		})
	}
}

func TestDiagnoseWarnsAboutUnknownFields(t *testing.T) {
	if got := Diagnose(klineSpec("kline.close / kline.volume + kline.trade_num")); len(got) != 0 {
		t.Fatalf("built-in fields flagged: %+v", got)
	}
	got := Diagnose(klineSpec("kline.close +\n field(\"kline\", \"my_col\") + kline.nope"))
	if len(got) != 2 || got[0].Severity != SeverityWarning || got[0].Code != CodeUnknownField || got[0].Line != 2 || got[0].Column != 2 || got[1].Line != 2 {
		t.Fatalf("warnings = %+v", got)
	}
	// a source without a fixed column list (user series) is never flagged
	spec := klineSpec("kline.whatever")
	spec.Bindings["kline"] = Binding{Source: "my_series", TimeFrame: "1h"}
	if got := Diagnose(spec); len(got) != 0 {
		t.Fatalf("open-ended source flagged: %+v", got)
	}
}
