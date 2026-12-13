package ma

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/strat"
	ta "github.com/banbox/banta"
)

func init() {
	// 注册策略到banbot中，后续在配置文件中使用ma:demo即可引用此策略
	// `init`函数是go中的特殊函数，会在当前包被导入时立刻执行
	strat.AddStratGroup("ma", map[string]strat.FuncMakeStrat{
		"dca":        DCA,
		"openClose":  openClose,
		"demo":       Demo,
		"demo_er":    DemoER,
		"demo2":      DemoInfo,
		"demo_batch": BatchDemo,
		"demo_exit":  CustomExitDemo,
		"edit_pairs": editPairs,
		"trail_stop": TrailStop,
		"ws":         ws,
		"postApi":    PostApi,
	})
}

func Demo(pol *config.RunPolicyConfig) *strat.TradeStrat {
	smlLen := int(pol.Def("smlLen", 5, core.PNorm(3, 10)))
	bigLen := int(pol.Def("bigLen", 20, core.PNorm(10, 40)))
	return &strat.TradeStrat{
		Spec: strat.Spec{
			WarmupNum: 100,
		},
		Handlers: strat.Handlers{
			OnData: func(s *strat.StratJob, _ *strat.DataEvent) {
				e := s.Env
				ma5 := ta.SMA(e.Close, smlLen)
				ma20 := ta.SMA(e.Close, bigLen)
				maCrx := ta.Cross(ma5, ma20)

				if maCrx == 1 {
					s.Enter(strat.Long, strat.Tag("long"), strat.Quiet())
					if s.Orders().Count(strat.Short) > 0 {
						s.Exit(strat.Tag("exitS"), strat.OnSide(strat.Short), strat.Quiet())
					}
				} else if maCrx == -1 {
					s.Enter(strat.Short, strat.Tag("short"), strat.Quiet())
					if s.Orders().Count(strat.Long) > 0 {
						s.Exit(strat.Tag("exitL"), strat.OnSide(strat.Long), strat.Quiet())
					}
				}
			},
		},
	}
}
