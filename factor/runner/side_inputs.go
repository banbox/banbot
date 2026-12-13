package runner

import (
	"context"
	"errors"
	"slices"

	fcore "github.com/banbox/banbot/factor/core"
	finputs "github.com/banbox/banbot/factor/inputs"
	fpanel "github.com/banbox/banbot/factor/panel"
	ormFin "github.com/banbox/banbot/orm/fin"
	"github.com/banbox/banbot/orm/refdata"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"
)

func (c InputConfig) sideInputs() fcore.SideInputs {
	return fcore.SideInputs{Fin: c.Fin, Membership: c.Membership}
}

func universeSIDs(u fcore.Universe) []int32 {
	all := slices.Concat(u.Investable, u.Reference, u.Tradable, u.Evaluation, u.Tracked)
	slices.Sort(all)
	return slices.Compact(all)
}

// resolveFinSource returns the fundamentals source of a run. A configured source is used as is. Otherwise, when
// the plan reads fundamentals, the configured loader is asked once: a replay loads its whole window into a
// fixed set, live creates a store that can be reloaded after new reports were stored.
func resolveFinSource(ctx context.Context, c InputConfig, plan *fcore.Plan, live bool) (fcore.FinSource, error) {
	specs := plan.FinInputs()
	if c.Fin != nil || len(specs) == 0 {
		return c.Fin, nil
	}
	if c.FinLoader == nil {
		return nil, errors.New("runner: the plan reads fundamentals; set Config.Fin or Config.FinLoader")
	}
	sids := universeSIDs(c.Snapshot.Universe)
	if live {
		store := finputs.NewFinStore(c.FinLoader, specs, sids, finputs.FinWindow{})
		if err := store.Reload(ctx); err != nil {
			return nil, err
		}
		return store, nil
	}
	var window finputs.FinWindow
	for i, chunk := range c.Chunks {
		if i == 0 || chunk.From < window.FromMS {
			window.FromMS = chunk.From
		}
		window.ToMS = max(window.ToMS, chunk.To)
	}
	return finputs.LoadFinSet(ctx, c.FinLoader, specs, sids, window)
}

// RefreshFundamentals reloads the fundamentals timelines of a live run and swaps them in atomically; the next
// decision reads the new set. Call it after new reports or restatements were stored (ormFin.SyncFundamentalsDue).
// It is a no-op when the plan reads no fundamentals or the source is not a reloadable store.
func (l *Live) RefreshFundamentals(ctx context.Context) error {
	if store, ok := l.c.Fin.(*finputs.FinStore); ok {
		return store.Reload(ctx)
	}
	return nil
}

// FinQueries is the part of *ormStorage.Queries the fundamentals paths of the factor engine read.
type FinQueries interface {
	LoadFinTimelines(ctx context.Context, opts ormFin.FinLoadOptions) (map[int32]*ormFin.FinTimeline, *errs.Error)
	GetFinFingerprint(ctx context.Context, statement string, fromMS, toMS int64) (ormFin.FinFingerprint, *errs.Error)
	FinPublishedBetween(ctx context.Context, statement string, fromMS, toMS int64) ([]int32, *errs.Error)
}

var _ FinQueries = ormFin.Store{}

// OrmFin is the production fundamentals access of the factor engine: it implements factor.FinLoader (timelines
// for leaves and panels) and factor.FinChangeFeed (panel cache invalidation) over the stored statements.
type OrmFin struct{ q FinQueries }

// NewOrmFin wraps a query handle (*ormStorage.Queries).
func NewOrmFin(q FinQueries) *OrmFin { return &OrmFin{q: q} }

var (
	_ finputs.FinLoader    = (*OrmFin)(nil)
	_ fpanel.FinChangeFeed = (*OrmFin)(nil)
)

func (o *OrmFin) LoadFin(ctx context.Context, opts ormFin.FinLoadOptions) (map[int32]*ormFin.FinTimeline, error) {
	timelines, err := o.q.LoadFinTimelines(ctx, opts)
	if err != nil {
		return nil, err
	}
	return timelines, nil
}

func (o *OrmFin) FinFingerprint(ctx context.Context, statement string, fromMS, toMS int64) (ormFin.FinFingerprint, error) {
	fp, err := o.q.GetFinFingerprint(ctx, statement, fromMS, toMS)
	if err != nil {
		return fp, err
	}
	return fp, nil
}

func (o *OrmFin) FinPublishedBetween(ctx context.Context, statement string, fromMS, toMS int64) ([]int32, error) {
	sids, err := o.q.FinPublishedBetween(ctx, statement, fromMS, toMS)
	if err != nil {
		return nil, err
	}
	return sids, nil
}

// storageFin answers FinQueries from a storage, taking a pooled connection for each call.
type storageFin struct{ storage *ormStorage.Storage }

// NewStorageFin is NewOrmFin over a storage: every load takes its own pooled connection, so the value can live
// as long as the run (replay window load, live reloads, panel refreshes).
func NewStorageFin(storage *ormStorage.Storage) *OrmFin {
	return &OrmFin{q: storageFin{storage: storage}}
}

func (s storageFin) LoadFinTimelines(ctx context.Context, opts ormFin.FinLoadOptions) (map[int32]*ormFin.FinTimeline, *errs.Error) {
	q, conn, err := s.storage.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Release()
	return ormFin.On(q).LoadFinTimelines(ctx, opts)
}

func (s storageFin) GetFinFingerprint(ctx context.Context, statement string, fromMS, toMS int64) (ormFin.FinFingerprint, *errs.Error) {
	q, conn, err := s.storage.Conn(ctx)
	if err != nil {
		return ormFin.FinFingerprint{}, err
	}
	defer conn.Release()
	return ormFin.On(q).GetFinFingerprint(ctx, statement, fromMS, toMS)
}

func (s storageFin) FinPublishedBetween(ctx context.Context, statement string, fromMS, toMS int64) ([]int32, *errs.Error) {
	q, conn, err := s.storage.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Release()
	return ormFin.On(q).FinPublishedBetween(ctx, statement, fromMS, toMS)
}

// LoadStorageMembership loads the whole stored membership history as the as-of index of a run.
func LoadStorageMembership(ctx context.Context, storage *ormStorage.Storage) (*refdata.MembershipIndex, error) {
	q, conn, err := storage.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Release()
	index, err := refdata.LoadMembershipIndex(ctx, q)
	if err != nil {
		return nil, err
	}
	return index, nil
}
