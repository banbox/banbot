package derive

import "testing"

// The identity (hash and series id) of a program is persisted with its stored series, so compiling an
// expression must keep producing the same program: the constant window of a rolling function stays a number
// op of the program. The hashes were produced by the compiler that
// preceded the shared exprlang front end.
func TestIdentityPinned(t *testing.T) {
	legs := map[string]Leg{"A": {Symbol: "A"}, "B": {Symbol: "B"}}
	for _, c := range []struct{ expr, want string }{
		{"ma(A,5)", "c9647fb2f8b5fb8a54d8a891c6abd748f3314cb2100f8ae6c106f6b0aed3c29b"},
		{"corr(A,B,10)-lag(A,2)", "636b861e53f182e34a78dc52120afddab3fa4d44409b3cdbf7ccf4393c0b5040"},
		{"A+B", "bc18042f23c8d8e964d6f2db672e9ee4aa5e3ad52c6ebca5632733bddb98f0d1"},
	} {
		got, err := Canonical(&Spec{TimeFrame: "1m", Legs: legs, Outputs: []Output{{"o", c.expr}}})
		if err != nil || got != c.want {
			t.Errorf("%s: identity %s (err %v), want %s", c.expr, got, err, c.want)
		}
	}
}

func TestSpacedFieldReferenceIsTheSameProgram(t *testing.T) {
	legs := map[string]Leg{"A": {Symbol: "A"}}
	spaced, err1 := Canonical(&Spec{TimeFrame: "1m", Legs: legs, Outputs: []Output{{"o", "A . close"}}})
	tight, err2 := Canonical(&Spec{TimeFrame: "1m", Legs: legs, Outputs: []Output{{"o", "A.close"}}})
	if err1 != nil || err2 != nil || spaced != tight {
		t.Fatalf("A . close = %s (%v), A.close = %s (%v)", spaced, err1, tight, err2)
	}
	const old = "56db5db72b3bc25b8fce4721e9de29d1a51e895753a41d9e76f5162b09f7391d" // hash of the preceding compiler
	if spaced != old {
		t.Fatalf("identity %s, want %s", spaced, old)
	}
}
