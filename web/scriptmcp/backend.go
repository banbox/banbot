package scriptmcp

import (
	"context"
	"sync"
	"time"

	"github.com/banbox/banbot/script"
)

// Backend adapts script.Store and script.Registry to the tool interfaces.
// Activation trigger scopes (symbols, timeframes, cron) are kept in memory for
// display and fingerprinting; the persisted truth is the store's active version.
type Backend struct {
	S   script.Store
	R   *script.Registry
	Eng Engine

	mu     sync.Mutex
	scopes map[string]scopeInfo
	metas  map[string]progInfo // store hash -> compiled meta and program hash
}

type scopeInfo struct {
	act Activation
	at  int64
}

// NewBackend builds the adapter. r may be nil, in which case a registry over s is created.
func NewBackend(s script.Store, r *script.Registry) *Backend {
	if r == nil {
		r = script.NewRegistry(s, script.RegistryOptions{OnAutoRollback: script.RecordAutoRollbacks(s, nil)})
	}
	return &Backend{S: s, R: r, Eng: DefaultEngine(), scopes: map[string]scopeInfo{}, metas: map[string]progInfo{}}
}

// progInfo caches what compiling a stored version yields. The program hash,
// not the store's source hash, is the identity used by fingerprints and runs.
type progInfo struct {
	meta script.Meta
	hash string
}

func (b *Backend) meta(name, storeHash, source string) progInfo {
	b.mu.Lock()
	pi, ok := b.metas[storeHash]
	b.mu.Unlock()
	if ok {
		return pi
	}
	pi = progInfo{hash: storeHash}
	if p, err := b.Eng.Compile(name, source, ""); err == nil {
		pi = progInfo{meta: p.Meta, hash: p.Hash}
		b.mu.Lock()
		b.metas[storeHash] = pi
		b.mu.Unlock()
	}
	return pi
}

func (b *Backend) version(name string, info script.VersionInfo, source string, withSource bool) Version {
	pi := b.meta(name, info.Hash, source)
	m := pi.meta
	v := Version{Name: name, Version: info.N, Hash: pi.hash, Slot: m.Slot, Capabilities: m.Capabilities, Meta: m,
		Note: info.Note, Author: info.Author, CreatedMS: info.CreatedMS}
	if withSource {
		v.Source = source
	}
	return v
}

func (b *Backend) Put(_ context.Context, req PutRequest) (Version, bool, error) {
	before := 0
	if h, err := b.S.History(req.Name); err == nil {
		before = len(h)
	}
	n, _, err := b.S.Put(req.Name, req.Source, req.Note, req.Author)
	if err != nil {
		return Version{}, false, err
	}
	src, info, err := b.S.Get(req.Name, n)
	if err != nil {
		return Version{}, false, err
	}
	if req.Program != nil {
		b.mu.Lock()
		b.metas[info.Hash] = progInfo{meta: req.Program.Meta, hash: req.Program.Hash}
		b.mu.Unlock()
	}
	return b.version(req.Name, info, src, false), n > before, nil
}

func (b *Backend) Get(_ context.Context, name string, version int) (Version, error) {
	src, info, err := b.S.Get(name, version)
	if err != nil {
		return Version{}, err
	}
	return b.version(name, info, src, true), nil
}

func (b *Backend) List(_ context.Context) ([]Version, error) {
	names, err := b.S.List()
	if err != nil {
		return nil, err
	}
	out := make([]Version, 0, len(names))
	for _, n := range names {
		src, info, err := b.S.Get(n, 0)
		if err != nil {
			continue
		}
		out = append(out, b.version(n, info, src, false))
	}
	return out, nil
}

func (b *Backend) History(_ context.Context, name string) ([]Version, error) {
	hist, err := b.S.History(name)
	if err != nil {
		return nil, err
	}
	out := make([]Version, 0, len(hist))
	for _, info := range hist {
		src, _, err := b.S.Get(name, info.N)
		if err != nil {
			continue
		}
		out = append(out, b.version(name, info, src, false))
	}
	return out, nil
}

func (b *Backend) Active(name string) (Active, bool) {
	ver, info, err := b.S.Active(name)
	if err != nil || ver <= 0 {
		return Active{}, false
	}
	src, _, err := b.S.Get(name, ver)
	if err != nil {
		return Active{}, false
	}
	pi := b.meta(name, info.Hash, src)
	m := pi.meta
	b.mu.Lock()
	sc := b.scopes[name]
	b.mu.Unlock()
	return Active{Name: name, Version: ver, Hash: pi.hash, Slot: m.Slot, Capabilities: m.Capabilities,
		Symbols: sc.act.Symbols, Timeframes: sc.act.Timeframes, Cron: sc.act.Cron, TickMS: sc.act.TickMS, OrderEvents: sc.act.OrderEvents, ActivatedMS: max(info.ActivatedMS, sc.at)}, true
}

func (b *Backend) ActiveAll() []Active {
	names, _ := b.S.List()
	var out []Active
	for _, n := range names {
		if a, ok := b.Active(n); ok {
			out = append(out, a)
		}
	}
	return out
}

func (b *Backend) Activate(_ context.Context, v Version, act Activation) error {
	if _, err := b.R.Activate(v.Name, v.Version); err != nil {
		return err
	}
	b.mu.Lock()
	b.scopes[v.Name] = scopeInfo{act: act, at: time.Now().UnixMilli()}
	b.mu.Unlock()
	return nil
}

// Rollback re-activates the exact version chosen by the caller.
func (b *Backend) Rollback(ctx context.Context, v Version) error {
	b.mu.Lock()
	act := b.scopes[v.Name].act
	b.mu.Unlock()
	return b.Activate(ctx, v, act)
}

func (b *Backend) Disable(_ context.Context, name string) error {
	if err := b.R.Disable(name); err != nil {
		return err
	}
	b.mu.Lock()
	delete(b.scopes, name)
	b.mu.Unlock()
	return nil
}
