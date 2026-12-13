package entry

import (
	"context"

	"github.com/banbox/banbot/tools/dataio"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/data/feaserver"
	"github.com/banbox/banexg/errs"
)

// RunDataServer serves a gRPC data feeder on listen (empty: :6789), with a message limit of maxMsgMB MiB (0: 100).
func RunDataServer(p Process, listen string, maxMsgMB int) *errs.Error {
	session, snapshot, err := openExplicitEntrySession(p)
	if err != nil {
		return err
	}
	defer session.close()
	rt, err := session.newRuntime(snapshot, core.RunModeData, btime.UTCStamp())
	if err != nil {
		return err
	}
	defer func() { rt.Shutdown() }()

	runtimeFor := feaserver.DataServerRuntimeFactory(func(ctx context.Context, name, market string) (*data.RuntimeDeps, func(), *errs.Error) {
		return session.identityRuntime(ctx, rt, snapshot, name, market)
	})
	server, err := feaserver.NewDataServer(runtimeFor, rt.Core.Log(), feaserver.Options{Address: listen, MaxMsgBytes: maxMsgMB << 20})
	if err != nil {
		return err
	}
	defer func() { server.Stop(); server.Join() }()
	return server.Serve(rt.Context())
}

// RunCorrelation calculates a symbol correlation matrix of the market.
func RunCorrelation(p Process, marketLabel string, opts dataio.CorrelationOptions) *errs.Error {
	session, snapshot, err := openExplicitEntrySession(p)
	if err != nil {
		return err
	}
	defer session.close()
	rt, err := session.newRuntime(snapshot, core.RunModeData, btime.UTCStamp())
	if err != nil {
		return err
	}
	defer func() { rt.Shutdown() }()

	market, err := rt.Markets.Pick("correlation", marketLabel, marketFlagHint)
	if err != nil {
		return err
	}
	q, conn, err := runtimeToolQueries(rt, snapshot.View(), "correlation", market.Label)
	if err != nil {
		return err
	}
	defer conn.Release()
	deps := rt.BizDeps()
	return dataio.CalcCorrelation(opts, &dataio.CorrelationRuntimeDeps{
		Queries: q, Runtime: deps, Market: market, Logger: rt.Core.Log(),
	})
}

// RunKlineConsistency compares a recorded live dump with the configured runtime's local series. It takes the
// normal runtime config because its symbol identity and storage cannot be inferred from the dump alone.
func RunKlineConsistency(p Process, marketLabel, dumpPath string) error {
	session, snapshot, err := openExplicitEntrySession(p)
	if err != nil {
		return err
	}
	defer session.close()
	rt, err := session.newRuntime(snapshot, core.RunModeData, btime.UTCStamp())
	if err != nil {
		return err
	}
	defer func() { rt.Shutdown() }()
	market, err := rt.Markets.Pick("live kline comparison", marketLabel, marketFlagHint)
	if err != nil {
		return err
	}
	q, conn, err := runtimeToolQueries(rt, snapshot.View(), "live kline comparison", market.Label)
	if err != nil {
		return err
	}
	defer conn.Release()
	return dataio.TestKLineConsistency(snapshot.ParsePath(dumpPath), dataio.KlineConsistencyDeps{
		Queries: q, Symbols: rt.Symbols, Market: market, Logger: rt.Core.Log(), Location: snapshot.Location(),
	})
}
