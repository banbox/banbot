package setup

import (
	"context"

	"os"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/web/workspace/fail"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/bex"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5"
	"gopkg.in/yaml.v3"
)

var dbProbes = make(chan struct{}, 2)
var exchangeProbes = make(chan struct{}, 1)

func (d *Draft) expanded(path ...string) string {
	node, _ := d.lookup(path...)
	if node == nil || node.Kind != yaml.ScalarNode || node.Tag == "!!null" {
		return ""
	}
	return os.ExpandEnv(node.Value)
}

// Test checks the connectivity of the database or of one market of the candidate configuration
// without saving it. A failed check is a 422 whose fields name the field at fault.
func (s *Service) Test(parent context.Context, request ChangeRequest) error {
	if request.Target != "database" && request.Target != "market" {
		return fail.New(400, "Invalid connection check")
	}
	draft, selected, err := s.candidate(request)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(parent, 8*time.Second)
	defer cancel()
	var field, code string
	if request.Target == "database" {
		select {
		case dbProbes <- struct{}{}:
			defer func() { <-dbProbes }()
		default:
			return fail.New(429, "Connection check is busy")
		}
		field = "database.url"
		code = ProbeDatabase(ctx, draft.expanded("database", "url"))
	} else {
		select {
		case exchangeProbes <- struct{}{}:
		default:
			return fail.New(429, "Connection check is busy")
		}
		result := make(chan [2]string, 1)
		goroutine.Go(parent, "setup.Service.Test", func() {
			defer func() { <-exchangeProbes }()
			key, issue := probeMarket(ctx, draft, draft.marketLabel(selected[1]))
			result <- [2]string{key, issue}
		})
		select {
		case issue := <-result:
			field, code = issue[0], issue[1]
		case <-ctx.Done():
			field, code = "market.venue", "connection_failed"
		}
	}
	if code != "" {
		return fail.WithFields(422, "Connection check failed", map[string]string{field: code})
	}
	return nil
}

// ProbeDatabase connects to the PostgreSQL-compatible database at value and returns "" or the reason code.
func ProbeDatabase(ctx context.Context, value string) string {
	if value == "" {
		return "required"
	}
	if _, ok := parseDBURL(value); !ok {
		return "invalid"
	}
	cfg, err := pgx.ParseConfig(value)
	if err != nil {
		return "invalid"
	}
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return "connection_failed"
	}
	defer conn.Close(ctx)
	if err := conn.Ping(ctx); err != nil {
		return "connection_failed"
	}
	return ""
}

// probeMarket checks that the data venue of one market of the draft answers a public market-data request.
// The venue is looked up in the banexg registry: an unknown id or one without market data is reported on the
// venue field, an unsupported market type on the type field.
func probeMarket(ctx context.Context, draft *Draft, label string) (string, string) {
	if label == "" {
		return "market.label", "required"
	}
	name := draft.marketDataVenue(label)
	if name == "" {
		return "market.venue", "required"
	}
	if !namePattern.MatchString(name) || !bex.Supports[banexg.Venue](name) {
		return "market.venue", "invalid"
	}
	if !bex.Supports[banexg.TickerFetcher](name) {
		return "market.venue", "unsupported"
	}
	market := draft.expanded("markets", label, "type")
	options := map[string]any{}
	if market != "" {
		options[banexg.OptMarketType] = market
	}
	var proxy map[string]any
	if node, _ := draft.lookup("venues", name, "proxy"); node != nil && node.Kind == yaml.ScalarNode {
		proxy = map[string]any{"proxy": os.ExpandEnv(node.Value)}
	}
	options[banexg.OptProxy] = config.ExchangeProxyOption(proxy)
	client, fail := bex.New(name, options)
	if fail != nil {
		if fail.Code == errs.CodeBadExgName {
			return "market.venue", "invalid"
		}
		return "market.type", "invalid"
	}
	defer client.Close()
	if market == "" {
		market = client.Info().MarketType
	}
	tickerFetcher, hasTickers := client.(banexg.TickerFetcher)
	if !hasTickers || !client.HasApi(banexg.ApiFetchTickers, market) {
		return "market.type", "unsupported"
	}
	probeCtx, cancelProbe := context.WithTimeout(ctx, 5*time.Second)
	defer cancelProbe()
	params := map[string]any{banexg.ParamContext: probeCtx, banexg.ParamNoCache: true}
	if market != "" {
		params[banexg.ParamMarket] = market
	}
	tickers, fail := tickerFetcher.FetchTickers(nil, params)
	if fail != nil || len(tickers) == 0 {
		if fail != nil && (fail.Code == errs.CodeUnsupportMarket || fail.Code == errs.CodeParamRequired) {
			return "market.type", "unsupported"
		}
		return "market.venue", "connection_failed"
	}
	return "", ""
}
