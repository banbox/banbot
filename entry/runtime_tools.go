package entry

import (
	"context"

	"github.com/banbox/banbot/tools/dataio"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/data/feaserver"
	"github.com/banbox/banexg/errs"
	"github.com/spf13/cobra"
)

func runExplicitDataServer(args *config.CmdArgs) *errs.Error {
	session, snapshot, err := openExplicitEntrySession(args)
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
	server, err := feaserver.NewDataServer(runtimeFor, rt.Core.Log(), feaserver.Options{Address: args.Listen, MaxMsgBytes: args.MaxMsgMB << 20})
	if err != nil {
		return err
	}
	defer func() { server.Stop(); server.Join() }()
	return server.Serve(rt.Context())
}

func runExplicitCorrelation(args *config.CmdArgs) *errs.Error {
	session, snapshot, err := openExplicitEntrySession(args)
	if err != nil {
		return err
	}
	defer session.close()
	rt, err := session.newRuntime(snapshot, core.RunModeData, btime.UTCStamp())
	if err != nil {
		return err
	}
	defer func() { rt.Shutdown() }()

	market, err := rt.Markets.Pick("correlation", args.Market, marketFlagHint)
	if err != nil {
		return err
	}
	q, conn, err := runtimeToolQueries(rt, snapshot.View(), "correlation", market.Label)
	if err != nil {
		return err
	}
	defer conn.Release()
	deps := rt.BizDeps()
	return dataio.CalcCorrelation(args, &dataio.CorrelationRuntimeDeps{
		Queries: q, Runtime: deps, Market: market, Logger: rt.Core.Log(),
	})
}

// NewRuntimeKlineConsistencyCommand compares a recorded live dump with the
// configured runtime's local series. It deliberately exposes normal runtime
// config flags because its symbol identity and storage cannot be inferred from
// the dump alone.
func NewRuntimeKlineConsistencyCommand() *cobra.Command {
	args := &config.CmdArgs{}
	options := &runtimeCommandFlags{}
	command := &cobra.Command{
		Use:     "test-live-bars DUMP_FILE",
		Aliases: []string{"test_live_bars"},
		Short:   "compare live-trade klines with local data",
		Args:    cobra.ExactArgs(1),
		RunE: func(command *cobra.Command, values []string) error {
			args.ExplicitFlags = explicitCommandFlags(command)
			args.BTStrictSet = command.Flags().Changed("bt-strict")
			args.NetDisable, args.CPUProfile, args.MemProfile = options.netDisable, options.cpuProfile, options.memProfile
			return runExplicitKlineConsistency(args, values[0])
		},
	}
	bindCommonFlags(args, options, command.Flags(), true)
	bindMarket(args, command.Flags())
	return command
}

func runExplicitKlineConsistency(args *config.CmdArgs, dumpPath string) error {
	session, snapshot, err := openExplicitEntrySession(args)
	if err != nil {
		return err
	}
	defer session.close()
	rt, err := session.newRuntime(snapshot, core.RunModeData, btime.UTCStamp())
	if err != nil {
		return err
	}
	defer func() { rt.Shutdown() }()
	market, err := rt.Markets.Pick("live kline comparison", args.Market, marketFlagHint)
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
