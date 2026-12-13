package dashboard

import (
	"context"
	"slices"
	"strings"

	"github.com/banbox/banbot/core"
	rpc "github.com/banbox/banbot/notify/channel"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/live/portfolio"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
)

// toolOps are the account reads and the kill switch tools that have no dashboard route of their own.
func (h *Dashboard) ToolOps() []op.Op {
	return []op.Op{
		common.AccountOp(h.Core, op.Meta{Name: "get_config", Level: op.Read, Idempotent: true,
			Summary: "Read the credential-free operational configuration for the selected account"},
			func(_ context.Context, account string, _ struct{}) (*configInfo, error) { return h.configInfo(account) }),
		common.AccountOp(h.Core, op.Meta{Name: "query_series", Level: op.Read, Idempotent: true, Paging: &op.Paging{Max: 998, Default: 100},
			Summary: "Read a page of raw time-series values, including custom fields and nulls"}, h.querySeries),
		common.AccountOp(h.Core, op.Meta{Name: "get_inspect_result", Level: op.Read, Idempotent: true,
			Summary: "Read the latest inspector findings for the selected account"},
			func(_ context.Context, account string, _ struct{}) (mcpInspectResult, error) {
				return mcpReadInspectResult(account)
			}),
		common.AccountOp(h.Core, op.Meta{Name: "get_notification_status", Path: "/settings_notifications", Level: op.Read, Idempotent: true, NoStore: true,
			Summary: "Read which notification channels are configured and enabled for the account (credentials are never returned). Use it to check where alerts go. Sending a test message is dashboard-only (administrator, audited) and is not available here"},
			h.notificationStatus),
	}
}

// configInfo is the credential-free view of the operational configuration.
type configInfo struct {
	Name            string           `json:"name"`
	Account         string           `json:"account"`
	Markets         []core.MarketRef `json:"markets"`
	Pairs           any              `json:"pairs"`
	Timeframes      any              `json:"timeframes"`
	Strategies      any              `json:"strategies"`
	BaseCurrency    string           `json:"base_currency"`
	QuoteCurrencies any              `json:"quote_currencies"`
	MaxOpenOrders   int              `json:"max_open_orders"`
	MaxSimulOpen    int              `json:"max_simul_open"`
	DisplayTimezone string           `json:"display_timezone"`
	NoTrade         *bool            `json:"no_trade,omitempty"`
}

func (h *Dashboard) configInfo(account string) (*configInfo, error) {
	cfg := h.ConfigView()
	if cfg == nil {
		return nil, &mcp.ToolError{Code: mcp.CodeUnavailable, Stage: "execution", Field: "config", Reason: "runtime configuration is required"}
	}
	info := &configInfo{Name: cfg.Name, Account: account, Markets: h.MarketRefs(), Pairs: cfg.Pairs, Timeframes: cfg.RunTimeframes,
		Strategies: cfg.Strats(), BaseCurrency: cfg.BaseCurrency, QuoteCurrencies: cfg.QuoteCurrencies(), MaxOpenOrders: cfg.MaxOpenOrders,
		MaxSimulOpen: cfg.MaxSimulOpen, DisplayTimezone: cfg.DisplayTimezone}
	if acc := cfg.Accounts[account]; acc != nil {
		noTrade := acc.NoTrade
		info.NoTrade = &noTrade
	}
	return info, nil
}

type querySeriesIn struct {
	op.PageIn
	Source    string   `json:"source" validate:"required"`
	Timeframe string   `json:"timeframe,omitempty"`
	Fields    []string `json:"fields,omitempty"`
	SID       int32    `json:"sid" validate:"gt=0"`
	StartMS   int64    `json:"start_ms" validate:"gt=0"`
	EndMS     int64    `json:"end_ms" validate:"gt=0"`
}

func (in *querySeriesIn) Validate() error {
	if strings.TrimSpace(in.Source) == "" || in.EndMS <= in.StartMS {
		return op.Invalid("range", "provide a source, a positive sid and a positive start before end")
	}
	for _, field := range in.Fields {
		if strings.TrimSpace(field) == "" || strings.Contains(field, ",") {
			return op.Invalid("fields", "use one nonempty name per field")
		}
	}
	return nil
}

// seriesPageOut is a page of a stored series; NextCursor continues after the last row.
type seriesPageOut struct {
	base.SeriesResult
	NextCursor string `json:"next_cursor,omitempty"`
}

func (o seriesPageOut) Next() string { return o.NextCursor }

func (h *Dashboard) querySeries(ctx context.Context, _ string, in querySeriesIn) (seriesPageOut, error) {
	after, err := op.ParseIntCursor(in.Cursor)
	if err != nil {
		return seriesPageOut{}, err
	}
	if after != 0 && (after < in.StartMS || after >= in.EndMS) {
		return seriesPageOut{}, op.Invalid("cursor", "cursor is outside the query window")
	}
	op.AnnotateSource(ctx, func(s *mcp.Source) { s.StartMS, s.EndMS = &in.StartMS, &in.EndMS })
	result, err := base.QuerySeries(ctx, h.Deps.DataDeps(), base.SeriesArgs{
		Source: in.Source, TimeFrame: in.Timeframe, SID: in.SID, Fields: strings.Join(in.Fields, ","),
		StartMS: max(in.StartMS, after), EndMS: in.EndMS, Limit: in.Limit + 2,
	})
	if err != nil {
		return seriesPageOut{}, &mcp.ToolError{Code: mcp.CodeUnavailable, Stage: "query", Field: "source", Reason: "could not read the requested series"}
	}
	rows := result.Data
	for len(rows) > 0 && rows[0].TimeMS <= after {
		rows = rows[1:]
	}
	out := seriesPageOut{SeriesResult: *result}
	if len(rows) > in.Limit {
		rows = rows[:in.Limit]
		out.NextCursor = op.IntCursor(rows[in.Limit-1].TimeMS)
	}
	if rows == nil {
		rows = []*orm.DataSeries{}
	}
	out.Data = rows
	return out, nil
}

// notificationOut lists the notification channels of an account and whether a test message may be sent.
type notificationOut struct {
	Channels     []rpc.NotificationChannel `json:"channels"`
	TestDelivery string                    `json:"test_delivery" jsonschema:"available, unavailable or forbidden"`
}

func (h *Dashboard) notificationStatus(ctx context.Context, account string, _ struct{}) (*notificationOut, error) {
	cfg := h.ConfigView()
	if cfg == nil {
		return nil, &mcp.ToolError{Code: mcp.CodeUnavailable, Stage: "lookup", Reason: "runtime configuration is unavailable"}
	}
	p, _ := op.PrincipalFrom(ctx)
	channels := rpc.NotificationChannels(cfg, account)
	delivery := "unavailable"
	switch {
	case !portfolio.CanTestSettingsNotifications(p, cfg, account):
		delivery = "forbidden"
	case slices.ContainsFunc(channels, func(channel rpc.NotificationChannel) bool { return channel.Enabled }):
		delivery = "available"
	}
	return &notificationOut{Channels: channels, TestDelivery: delivery}, nil
}
