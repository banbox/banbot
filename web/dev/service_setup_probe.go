package dev

import (
	"context"
	"os"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/bex"
	"github.com/banbox/banexg/errs"
	"github.com/gofiber/fiber/v2"
	"github.com/jackc/pgx/v5"
	"gopkg.in/yaml.v3"
)

var setupDBProbes = make(chan struct{}, 2)
var setupExchangeProbes = make(chan struct{}, 1)

func (d *setupDraft) expanded(path ...string) string {
	node, _ := d.lookup(path...)
	if node == nil || node.Kind != yaml.ScalarNode || node.Tag == "!!null" {
		return ""
	}
	return os.ExpandEnv(node.Value)
}

func (s *DevServer) postSetupTest(c *fiber.Ctx) error {
	request, ok := readSetupChange(c)
	if !ok {
		return setupError(c, 400, "Invalid connection check", nil)
	}
	if err := s.postSetupTestCore(c.UserContext(), request); err != nil {
		return setupReply(c, err)
	}
	return c.JSON(fiber.Map{"ok": true})
}

func (s *DevServer) postSetupTestCore(parent context.Context, request setupChangeRequest) error {
	if request.Target != "database" && request.Target != "market" {
		return newSetupFail(400, "Invalid connection check", nil)
	}
	draft, selected, err := s.setupCandidate(request)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(parent, 8*time.Second)
	defer cancel()
	var field, code string
	if request.Target == "database" {
		select {
		case setupDBProbes <- struct{}{}:
			defer func() { <-setupDBProbes }()
		default:
			return newSetupFail(429, "Connection check is busy", nil)
		}
		field = "database.url"
		code = probeSetupDatabase(ctx, draft.expanded("database", "url"))
	} else {
		select {
		case setupExchangeProbes <- struct{}{}:
		default:
			return newSetupFail(429, "Connection check is busy", nil)
		}
		result := make(chan [2]string, 1)
		go func() {
			defer func() { <-setupExchangeProbes }()
			key, issue := probeSetupMarket(ctx, draft, draft.marketLabel(selected[1]))
			result <- [2]string{key, issue}
		}()
		select {
		case issue := <-result:
			field, code = issue[0], issue[1]
		case <-ctx.Done():
			field, code = "market.venue", "connection_failed"
		}
	}
	if code != "" {
		return newSetupFail(422, "Connection check failed", map[string]string{field: code})
	}
	return nil
}

func probeSetupDatabase(ctx context.Context, value string) string {
	if value == "" {
		return "required"
	}
	if _, ok := parseSetupDBURL(value); !ok {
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

// probeSetupMarket checks that the data venue of one market of the draft answers a public market-data request.
// The venue is looked up in the banexg registry: an unknown id or one without market data is reported on the
// venue field, an unsupported market type on the type field.
func probeSetupMarket(ctx context.Context, draft *setupDraft, label string) (string, string) {
	if label == "" {
		return "market.label", "required"
	}
	name := draft.marketDataVenue(label)
	if name == "" {
		return "market.venue", "required"
	}
	if !setupName.MatchString(name) || !bex.Supports[banexg.Venue](name) {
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
	if transport := client.GetExg().HttpClient; transport != nil {
		transport.Timeout = 5 * time.Second
	}
	params := map[string]any{banexg.ParamContext: ctx, banexg.ParamNoCache: true}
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
