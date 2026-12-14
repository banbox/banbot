// Package sdk is the fixture of the reachability guard: every exported member below is a deliberate shape.
package sdk

import (
	"fixture.test/reach/db"
	"fixture.test/reach/internal/hooks"
)

// Open leaks a denied handle through a field of its result.
func Open() *Session { return &Session{} }

type Session struct {
	Name string
	Conn *db.Conn
}

// Safe yields nothing denied.
func Safe() int { return 1 }

// Facet leaks through a method of an exported type (a root: a literal's methods are reachable).
type Facet struct{}

func (Facet) Raw() *db.Conn { return nil }

// WithCallback hands a denied handle to author code through a callback parameter.
func WithCallback(cb func(p *db.Pool)) {}

// Global is reached through two embedded levels.
var Global *Holder

type Holder struct{ *Inner }
type Inner struct{ Pool db.Pool }

// Kernel is gated: only NewKernel returns it and that needs the token.
type Kernel struct{ c *db.Conn }

func (Kernel) Conn() *db.Conn { return nil }

func NewKernel(tok hooks.Token) Kernel { return Kernel{} }

// Leaked returns the gated type without the token.
func Leaked() Kernel { return Kernel{} }

// Hidden is clean: a type that only holds a denied handle in an unexported field.
type Hidden struct{ c *db.Conn }

func (h Hidden) Name() string { return "" }

// OnCall hands author code the caller of a request: a field or method that carries a credential is a finding,
// by its name or by the name of its type.
func OnCall(cb func(c *Caller)) {}

type Caller struct {
	User     string
	Token    string
	Session  APIKey
	TokenNum int // a counter is not a credential: only text, bytes and credential-typed values are
	note     string
}

type APIKey struct{ ID string }

func (*Caller) Password() string { return "" }

// SafeTokens is clean: the type is a root (a literal holds what the author put in) and nothing yields a value of it.
type SafeTokens struct{ Token string }
