package strat

import (
	"reflect"
	"strings"
	"testing"

	"github.com/banbox/banbot/internal/strathooks"
)

// zeroOf returns the zero value of the first parameter type of a function without naming it: the way code that
// cannot import internal/strathooks can still obtain a Token value.
func zeroOf[T any](_ func(*StratJob, T) JobEngine) T {
	var zero T
	return zero
}

func mustPanicWithoutToken(t *testing.T, name string, fn func()) {
	t.Helper()
	defer func() {
		r := recover()
		if r == nil {
			t.Errorf("%s accepted a token that did not come from the engine", name)
		} else if msg, _ := r.(string); !strings.Contains(msg, "capability token") {
			t.Errorf("%s panicked with %v", name, r)
		}
	}()
	fn()
}

// The engine entry points of strat need a token only this module can mint: a zero token (reachable through type
// inference from outside the module) and the empty struct literal that bansite compiled are refused.
func TestEngineEntryPointsRequireTheEngineToken(t *testing.T) {
	job := &StratJob{}
	if k := Kernel(job, strathooks.Mint()); k.Job() != job {
		t.Fatal("a minted token must open the kernel")
	}
	mustPanicWithoutToken(t, "Kernel(zero)", func() { Kernel(job, zeroOf(Kernel)) })
	mustPanicWithoutToken(t, "UnregisterStrategy(zero)", func() {
		var tok strathooks.Token
		UnregisterStrategy(tok, "x")
	})
	mustPanicWithoutToken(t, "RegisterStrategyResolver(zero)", func() {
		var tok strathooks.Token
		RegisterStrategyResolver(tok, "p:", StrategyResolver{Resolve: func(Host, string) (FuncMakeStrat, bool) { return nil, false }})
	})

	// the token has no exported field and is not the empty struct, so `struct{}{}` and a literal cannot build one
	tt := reflect.TypeFor[strathooks.Token]()
	if tt.Kind() != reflect.Struct || tt.NumField() == 0 {
		t.Fatalf("Token must be a struct with state, got %v", tt)
	}
	for i := range tt.NumField() {
		if tt.Field(i).IsExported() {
			t.Errorf("Token exports field %s: code outside the package could set it", tt.Field(i).Name)
		}
	}
	if reflect.TypeFor[struct{}]().AssignableTo(tt) {
		t.Error("struct{}{} is assignable to Token again")
	}
}
