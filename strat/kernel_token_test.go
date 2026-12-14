package strat

import (
	"context"
	"fmt"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/internal/goroutine"
	"reflect"
	"strings"
	"testing"
	"time"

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

// A refused token is an ordinary panic of the strategy's own code: nothing but the calling strategy fails, through
// the containment every author panic gets. A factory that trips it is a bad-parameter error of that strategy (the
// same coercion as `panic("x")`), and a handler that trips it in a run goroutine is delivered to the run's panic
// sink, which cancels that run (goroutine.Go), exactly like an author panic.
func TestRefusedTokenIsContainedLikeAnyStrategyPanic(t *testing.T) {
	job := &StratJob{}
	viaToken := func(*config.RunPolicyConfig) *TradeStrat {
		Kernel(job, zeroOf(Kernel))
		return nil
	}
	viaAuthor := func(*config.RunPolicyConfig) *TradeStrat { panic("author panic") }
	pol := &config.RunPolicyConfig{Name: "x"}
	for name, factory := range map[string]FuncMakeStrat{"token": viaToken, "author": viaAuthor} {
		stgy, bad := InvokeFactory(factory, pol)
		if stgy != nil || bad == nil {
			t.Errorf("%s: a panicking factory must be reported as a bad parameter, got %v %v", name, stgy, bad)
		}
	}

	got := make(chan error, 2)
	ctx := goroutine.WithSink(context.Background(), func(_ string, err error) { got <- err })
	for name, handler := range map[string]func(){
		"token":  func() { Kernel(job, zeroOf(Kernel)) },
		"author": func() { panic("author panic") },
	} {
		goroutine.Go(ctx, "strategy."+name, handler)
	}
	for i := 0; i < 2; i++ {
		select {
		case err := <-got:
			if !goroutine.IsPanic(err) {
				t.Errorf("delivered %v, want a goroutine panic", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("a panic was not delivered to the run's sink")
		}
	}
}

// An author registers a strategy from init, but cannot replace one: a taken name panics and leaves the original
// definition in place; only the engine token replaces it.
func TestRegisterStrategyRefusesATakenName(t *testing.T) {
	const name = "author_registry_test"
	first := func(*config.RunPolicyConfig) *TradeStrat { return &TradeStrat{Spec: Spec{Name: "first"}} }
	second := func(*config.RunPolicyConfig) *TradeStrat { return &TradeStrat{Spec: Spec{Name: "second"}} }
	RegisterStrategy(name, first)
	t.Cleanup(func() { deleteStratFactory(name) })
	func() {
		defer func() {
			if r := recover(); r == nil || !strings.Contains(fmt.Sprint(r), "already registered") {
				t.Errorf("registering a taken name must panic loudly, got %v", r)
			}
		}()
		RegisterStrategy(name, second)
	}()
	if got, _ := GetStrategyFactory(name); got(nil).Name != "first" {
		t.Fatal("the refused registration replaced the definition")
	}
	mustPanicWithoutToken(t, "ReplaceStrategy(zero)", func() {
		var tok strathooks.Token
		ReplaceStrategy(tok, name, second)
	})
	ReplaceStrategy(strathooks.Mint(), name, second)
	if got, _ := GetStrategyFactory(name); got(nil).Name != "second" {
		t.Fatal("the engine token must be able to replace a definition")
	}
}
