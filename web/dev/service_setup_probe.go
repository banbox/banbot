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
	if !ok || (request.Target != "database" && request.Target != "exchange") {
		return setupError(c, 400, "Invalid connection check", nil)
	}
	draft, _, response := s.setupCandidate(c, request)
	if draft == nil {
		return response
	}

	ctx, cancel := context.WithTimeout(c.UserContext(), 8*time.Second)
	defer cancel()
	var field, code string
	if request.Target == "database" {
		select {
		case setupDBProbes <- struct{}{}:
			defer func() { <-setupDBProbes }()
		default:
			return setupError(c, 429, "Connection check is busy", nil)
		}
		field = "database.url"
		code = probeSetupDatabase(ctx, draft.expanded("database", "url"))
	} else {
		select {
		case setupExchangeProbes <- struct{}{}:
		default:
			return setupError(c, 429, "Connection check is busy", nil)
		}
		result := make(chan [2]string, 1)
		go func() {
			defer func() { <-setupExchangeProbes }()
			key, issue := probeSetupExchange(ctx, draft)
			result <- [2]string{key, issue}
		}()
		select {
		case issue := <-result:
			field, code = issue[0], issue[1]
		case <-ctx.Done():
			field, code = "exchange.name", "connection_failed"
		}
	}
	if code != "" {
		return setupError(c, 422, "Connection check failed", map[string]string{field: code})
	}
	return c.JSON(fiber.Map{"ok": true})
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

func probeSetupExchange(ctx context.Context, draft *setupDraft) (string, string) {
	name := draft.expanded("exchange", "name")
	if name == "" {
		return "exchange.name", "required"
	}
	if !setupName.MatchString(name) {
		return "exchange.name", "invalid"
	}
	market, contract := draft.expanded("market_type"), draft.expanded("contract_type")
	if market == "" {
		return "market_type", "required"
	}
	options := map[string]any{
		banexg.OptMarketType: market, banexg.OptContractType: contract,
	}
	var proxy map[string]any
	if node, _ := draft.lookup("exchange", name, "proxy"); node != nil && node.Kind == yaml.ScalarNode {
		proxy = map[string]any{"proxy": os.ExpandEnv(node.Value)}
	}
	options[banexg.OptProxy] = config.ExchangeProxyOption(proxy)
	client, fail := bex.New(name, options)
	if fail != nil {
		if fail.Code == errs.CodeBadExgName {
			return "exchange.name", "invalid"
		}
		return "market_type", "invalid"
	}
	defer client.Close()
	if !client.HasApi(banexg.ApiFetchTickers, market) {
		return "market_type", "unsupported"
	}
	if transport := client.GetExg().HttpClient; transport != nil {
		transport.Timeout = 5 * time.Second
	}
	tickers, fail := client.FetchTickers(nil, map[string]any{
		banexg.ParamContext: ctx, banexg.ParamNoCache: true, banexg.ParamMarket: market,
	})
	if fail != nil || len(tickers) == 0 {
		if fail != nil && (fail.Code == errs.CodeUnsupportMarket || fail.Code == errs.CodeParamRequired) {
			return "market_type", "unsupported"
		}
		return "exchange.name", "connection_failed"
	}
	return "", ""
}
