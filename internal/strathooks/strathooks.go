// Package strathooks holds the capability token that gates the engine-facing entry points of package strat.
//
// strat keeps the per-bar state of a job unexported and hands the engine (strat/engine and its callers) a kernel
// through strat.Kernel; the registry administration (strat.UnregisterStrategy, strat.RegisterStrategyResolver) takes
// the same token. Strategy code can call those functions (strat is in the stable import set) but cannot produce a
// valid token:
//
//   - the package is internal, so no code outside this module can name Mint or the type;
//   - Token has an unexported field, so no composite literal outside this package builds a non-zero value and
//     `struct{}{}` is not assignable to it;
//   - a zero Token (reachable through generic type inference without naming the type) is not valid, and every
//     gated function panics on it;
//   - no exported symbol of the stable set returns a Token (archtest.TestSDKReachabilityDenyList treats Token as a
//     denied type).
//
// The boundary does not defend against reflect, unsafe or //go:linkname; hosts must reject those imports
// (bandoc guide strat_custom, "Host-side checks").
package strathooks

// Token proves that the caller is part of the engine side of this module.
type Token struct{ v uint32 }

const valid = 0x5ba7_700c

// Mint returns a valid token. Only code of this module can call it.
func Mint() Token { return Token{valid} }

// Valid reports whether t came from Mint.
func (t Token) Valid() bool { return t.v == valid }

// Require panics unless t is valid; gated functions call it first. It inlines to a compare and a rarely taken call.
func (t Token) Require() {
	if t.v != valid {
		denied()
	}
}

//go:noinline
func denied() {
	panic("strathooks: engine-only entry point called without the engine capability token")
}
