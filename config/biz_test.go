package config

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/llm"
	"gopkg.in/yaml.v3"
)

func TestLoadConfig(t *testing.T) {
	previousDir := DataDir
	t.Cleanup(func() { DataDir = previousDir })
	path := migrationFixture(t, "config.yml", "time_start: '20240101'\ntime_end: '20240201'\nstake_amount: 100\nrun_policy: [{name: Demo}]\n")
	args := CmdArgs{NoDefault: true, Configs: ArrString{path}, DataDir: filepath.Dir(path), ConfigData: "stake_amount: 200\n"}
	cfg, err := GetConfig(&args, false)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.StakeAmount != 200 || len(cfg.RunPolicy) != 1 {
		t.Fatal("ordinary loading lost overlay values")
	}
	if len(configBackups(t, path)) != 0 {
		t.Fatal("ordinary loading wrote to source")
	}
}

func TestParseConfigsTimerangeOverridesEarlierStartEnd(t *testing.T) {
	cfg := parseLayeredTimeConfig(t,
		"time_start: '20240101'\ntime_end: '20260101'\n",
		"timerange: 20240201-20240301\n",
	)

	wantStart, wantEnd, err := ParseTimeRange("20240201-20240301")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.TimeStart != "" || cfg.TimeEnd != "" {
		t.Fatalf("legacy time fields survived timerange override: %q - %q", cfg.TimeStart, cfg.TimeEnd)
	}
	if cfg.TimeRange.StartMS != wantStart || cfg.TimeRange.EndMS != wantEnd {
		t.Fatalf("resolved range = %d-%d, want %d-%d", cfg.TimeRange.StartMS, cfg.TimeRange.EndMS, wantStart, wantEnd)
	}
}

func TestParseConfigsStartEndOverrideEarlierTimerange(t *testing.T) {
	cfg := parseLayeredTimeConfig(t,
		"timerange: 20240101-20260101\n",
		"time_start: '20240201'\ntime_end: '20240301'\n",
	)

	wantStart, wantEnd, err := ParseTimeRange("20240201-20240301")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.TimeRangeRaw != "" {
		t.Fatalf("timerange survived time_start/time_end override: %q", cfg.TimeRangeRaw)
	}
	if cfg.TimeRange.StartMS != wantStart || cfg.TimeRange.EndMS != wantEnd {
		t.Fatalf("resolved range = %d-%d, want %d-%d", cfg.TimeRange.StartMS, cfg.TimeRange.EndMS, wantStart, wantEnd)
	}
}

func parseLayeredTimeConfig(t *testing.T, layers ...string) *Config {
	t.Helper()
	dir := t.TempDir()
	paths := make([]string, 0, len(layers))
	for i, layer := range layers {
		path := filepath.Join(dir, fmt.Sprintf("%d.yml", i))
		if err := os.WriteFile(path, []byte(layer), 0644); err != nil {
			t.Fatal(err)
		}
		paths = append(paths, path)
	}
	cfg, err := ParseConfigs(paths, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := cfg.Apply(&CmdArgs{}); err != nil {
		t.Fatal(err)
	}
	return cfg
}

func TestRunPolicyClonePreservesFieldsWithoutSharingMutableState(t *testing.T) {
	orig := &RunPolicyConfig{
		Index:         2,
		Name:          "clone_probe",
		Filters:       []*CommonPairFilter{{Name: "VolumePairFilter", Items: map[string]interface{}{"limit": 12}}},
		TimeFrames:    "1h,4h",
		RunTimeframes: []string{"1h", "4h"},
		RefineTF:      "15m",
		MaxPair:       8,
		MaxOpen:       7,
		MaxSimulOpen:  3,
		OrderBarMax:   500,
		StakeRate:     1.75,
		Dirt:          "long",
		StopLoss:      "2%",
		StratPerf:     &StratPerfConfig{Enable: true, MinOdNum: 6, MidWeight: 0.4},
		Pairs:         []string{"BTC/USDT:USDT", "ETH/USDT:USDT"},
		Params:        map[string]float64{"threshold": 0.003938123456789},
		PairParams:    map[string]map[string]float64{"BTC/USDT:USDT": {"threshold": 0.0042}},
		More:          map[string]interface{}{"custom": map[string]interface{}{"enabled": true}},
		defs:          map[string]*core.Param{"threshold": {Name: "threshold", Min: 0.001, Max: 0.01}},
		Score:         9.5,
	}

	clone := orig.Clone()
	if !reflect.DeepEqual(clone, orig) {
		t.Fatalf("clone lost fields:\n got: %#v\nwant: %#v", clone, orig)
	}

	clone.Filters[0].Items["limit"] = 99
	clone.RunTimeframes[0] = "5m"
	clone.StratPerf.MinOdNum = 99
	clone.Pairs[0] = "XRP/USDT:USDT"
	clone.Params["threshold"] = 1
	clone.PairParams["BTC/USDT:USDT"]["threshold"] = 1
	clone.More["custom"].(map[string]interface{})["enabled"] = false
	clone.defs["threshold"].Min = 1

	if got := orig.Filters[0].Items["limit"]; got != 12 {
		t.Fatalf("clone filter mutation changed original: %v", got)
	}
	if orig.RunTimeframes[0] != "1h" || orig.StratPerf.MinOdNum != 6 || orig.Pairs[0] != "BTC/USDT:USDT" {
		t.Fatal("clone slice or struct mutation changed original")
	}
	if orig.Params["threshold"] != 0.003938123456789 || orig.PairParams["BTC/USDT:USDT"]["threshold"] != 0.0042 {
		t.Fatal("clone parameter mutation changed original")
	}
	if got := orig.More["custom"].(map[string]interface{})["enabled"]; got != true {
		t.Fatalf("clone inline config mutation changed original: %v", got)
	}
	if orig.defs["threshold"].Min != 0.001 {
		t.Fatal("clone hyperparameter definition mutation changed original")
	}
}

func TestRunPolicyToYamlRoundTrip(t *testing.T) {
	want := &RunPolicyConfig{
		Name:          "yaml_probe",
		Filters:       []*CommonPairFilter{{Name: "VolumePairFilter", Items: map[string]interface{}{"limit": 12}}},
		TimeFrames:    "1h,4h",
		RunTimeframes: []string{"1h", "4h"},
		RefineTF:      "15m",
		MaxPair:       8,
		MaxOpen:       7,
		MaxSimulOpen:  3,
		OrderBarMax:   500,
		StakeRate:     1.75,
		Dirt:          "long",
		StopLoss:      "2%",
		StratPerf:     &StratPerfConfig{Enable: true, MinOdNum: 6, MidWeight: 0.4},
		Pairs:         []string{"BTC/USDT:USDT"},
		Params:        map[string]float64{"threshold": 0.003938123456789},
		PairParams:    map[string]map[string]float64{"BTC/USDT:USDT": {"threshold": 0.0042}},
		More:          map[string]interface{}{"custom_flag": true},
		Index:         4,
		Score:         9.5,
	}

	text := want.ToYaml()
	if text != want.ToYaml() {
		t.Fatal("policy YAML is not deterministic")
	}
	if strings.Contains(text, "index:") || strings.Contains(text, "score:") {
		t.Fatalf("runtime fields leaked into policy YAML:\n%s", text)
	}
	var wrapper struct {
		RunPolicy []*RunPolicyConfig `yaml:"run_policy"`
	}
	if err := yaml.Unmarshal([]byte("run_policy:\n"+text), &wrapper); err != nil {
		t.Fatal(err)
	}
	if len(wrapper.RunPolicy) != 1 {
		t.Fatalf("round trip policy count = %d", len(wrapper.RunPolicy))
	}
	got := wrapper.RunPolicy[0]
	got.Index, got.Score = want.Index, want.Score
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("policy YAML lost fields:\n got: %#v\nwant: %#v\nYAML:\n%s", got, want, text)
	}
}

func TestConfigClonePreservesOmittedFieldsAndDesensitizesLLMKeys(t *testing.T) {
	temperature := 0.25
	orig := &Config{
		CloseOnStuck:         7,
		BTLegacyIntrabar:     true,
		BTLegacyOrderMetrics: true,
		BTLegacyWallet:       true,
		BTNoKlineDownload:    true,
		HistoricalCoverage: &HistoricalCoverageConfig{
			BaselineEndMS: 200,
			Bars: map[string]map[string][]HistoricalCoverageRange{
				"BTC/USDT:USDT": {"1h": {{StartMS: 100, StopMS: 200}}},
			},
		},
		NTPLangCode:  "en-US",
		ShowLangCode: "zh-CN",
		BTInLive: &BtInLiveConfig{
			Cron: "0 3 * * *", Acount: "primary", MailTo: []string{"ops@example.com"},
		},
		TimeFrames: "1h,4h",
		LLMModels: map[string]*llm.LLMModelConfig{
			"primary": {
				Name: "gpt-probe", APIType: "openai", APIKey: "llm-secret", BaseURL: "https://llm.example",
				Temperature: &temperature,
				Payload:     map[string]interface{}{"response_format": map[string]interface{}{"type": "json_object"}},
			},
		},
	}

	clone := orig.Clone()
	if clone.CloseOnStuck != orig.CloseOnStuck || !clone.BTLegacyIntrabar || !clone.BTLegacyOrderMetrics ||
		!clone.BTLegacyWallet || !clone.BTNoKlineDownload ||
		clone.HistoricalCoverage == nil ||
		clone.NTPLangCode != orig.NTPLangCode ||
		clone.ShowLangCode != orig.ShowLangCode || clone.TimeFrames != orig.TimeFrames ||
		!reflect.DeepEqual(clone.BTInLive, orig.BTInLive) || !reflect.DeepEqual(clone.LLMModels, orig.LLMModels) {
		t.Fatalf("config clone lost fields:\n got: %#v\nwant: %#v", clone, orig)
	}
	clone.BTInLive.MailTo[0] = "changed@example.com"
	clone.HistoricalCoverage.Bars["BTC/USDT:USDT"]["1h"][0].StartMS = 150
	clone.LLMModels["primary"].BaseURL = "https://changed.example"
	*clone.LLMModels["primary"].Temperature = 1
	clone.LLMModels["primary"].Payload["response_format"].(map[string]interface{})["type"] = "text"
	if orig.BTInLive.MailTo[0] != "ops@example.com" ||
		orig.HistoricalCoverage.Bars["BTC/USDT:USDT"]["1h"][0].StartMS != 100 ||
		orig.LLMModels["primary"].BaseURL != "https://llm.example" ||
		*orig.LLMModels["primary"].Temperature != 0.25 ||
		orig.LLMModels["primary"].Payload["response_format"].(map[string]interface{})["type"] != "json_object" {
		t.Fatal("config clone shares omitted mutable fields")
	}

	sanitized := orig.Desensitize()
	model := sanitized.LLMModels["primary"]
	if model == nil || model.APIKey != "" || model.Name != "gpt-probe" || model.BaseURL != "https://llm.example" {
		t.Fatalf("LLM model secret retained or non-sensitive fields lost: %#v", model)
	}
	if orig.LLMModels["primary"].APIKey != "llm-secret" {
		t.Fatal("desensitizing LLM config mutated the source")
	}
}

func TestParseYmlConfigBTNoKlineDownload(t *testing.T) {
	cfg, err := ParseYmlConfig([]byte("bt_no_kline_download: true\n"), "")
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.BTNoKlineDownload {
		t.Fatal("bt_no_kline_download was not parsed")
	}
}

func TestDesensitizeDoesNotMutateOrShareSensitiveConfig(t *testing.T) {
	data := &Config{
		Markets: map[string]*MarketConfig{
			"crypto": {Venue: "binance", Type: "linear", Options: map[string]interface{}{"token": "market-option-token"}},
		},
		Venues: map[string]map[string]interface{}{"binance": {"proxy": "http://proxy-user:venue-proxy-password@127.0.0.1:7890"}},
		Accounts: map[string]*AccountConfig{
			"primary": {
				Venue:     "binance",
				StakeRate: 1.5,
				RPCChannels: []map[string]interface{}{{
					"name":    "alerts",
					"options": map[string]interface{}{"format": "compact"},
				}},
				APIServer: &AccPwdRole{Pwd: "account-password", Role: "admin"},
				Prod:      &ApiSecretConfig{APIKey: "prod-key", APISecret: "prod-secret", Password: "prod-password"},
				Test:      &ApiSecretConfig{APIKey: "test-key", APISecret: "test-secret", Password: "test-password"},
			},
		},
		Database: &DatabaseConfig{
			Url: "postgresql://db-user:db-password@localhost/banbot", Retention: "all", DbType: "questdb",
		},
		RPCChannels: map[string]map[string]interface{}{
			"alerts": {
				"type": "telegram", "token": "telegram-token", "chat_id": "telegram-chat",
				"options": map[string]interface{}{"format": "compact"},
			},
		},
		APIServer: &APIServerConfig{
			Enable: true, JWTSecretKey: "jwt-secret", CORSOrigins: []string{"https://dashboard.example"},
			Users: []*UserConfig{{
				Username: "operator", Password: "operator-password", AllowIPs: []string{"127.0.0.1"},
				AccRoles: map[string]string{"primary": "admin"}, ExpireHours: 24,
			}},
		},
		Mail: &MailConfig{Username: "mailer", Password: "mail-password"},
		LLMModels: map[string]*llm.LLMModelConfig{
			"primary": {Name: "gpt-probe", APIKey: "llm-secret", BaseURL: "https://llm.example"},
		},
	}

	first, err := data.Desensitize().DumpYaml()
	if err != nil {
		t.Fatal(err)
	}
	second, err := data.Desensitize().DumpYaml()
	if err != nil {
		t.Fatal(err)
	}
	if string(first) != string(second) {
		t.Fatal("repeated desensitized dumps differ")
	}
	for _, secret := range []string{
		"prod-key", "prod-secret", "prod-password", "test-key", "test-secret", "test-password",
		"account-password", "db-password", "telegram-token", "telegram-chat", "jwt-secret",
		"operator-password", "mail-password", "llm-secret", "venue-proxy-password", "market-option-token",
	} {
		if strings.Contains(string(first), secret) {
			t.Fatalf("desensitized YAML contains %q:\n%s", secret, first)
		}
	}

	account := data.Accounts["primary"]
	if account.Secret("binance", core.RunEnvProd).APIKey != "prod-key" ||
		account.Secret("binance", core.RunEnvTest).APIKey != "test-key" || account.APIServer.Pwd != "account-password" {
		t.Fatal("desensitizing mutated the live account credentials")
	}
	if data.Venues["binance"]["proxy"] != "http://proxy-user:venue-proxy-password@127.0.0.1:7890" ||
		data.Markets["crypto"].Options["token"] != "market-option-token" {
		t.Fatal("desensitizing mutated the live venue or market options")
	}

	sanitized := data.Desensitize()
	sanitized.Accounts["secondary"] = &AccountConfig{}
	sanitized.Accounts["primary"].StakeRate = 2
	sanitized.Accounts["primary"].RPCChannels[0]["options"].(map[string]interface{})["format"] = "verbose"
	sanitized.RPCChannels["alerts"]["options"].(map[string]interface{})["format"] = "verbose"
	sanitized.APIServer.CORSOrigins[0] = "https://changed.example"
	sanitized.APIServer.Users[0].AllowIPs[0] = "10.0.0.1"
	sanitized.APIServer.Users[0].AccRoles["primary"] = "viewer"

	if len(data.Accounts) != 1 || account.StakeRate != 1.5 {
		t.Fatal("desensitized account map or value shares mutable state")
	}
	if got := account.RPCChannels[0]["options"].(map[string]interface{})["format"]; got != "compact" {
		t.Fatalf("desensitized account RPC config mutation reached source: %v", got)
	}
	if got := data.RPCChannels["alerts"]["options"].(map[string]interface{})["format"]; got != "compact" {
		t.Fatalf("desensitized global RPC config mutation reached source: %v", got)
	}
	if data.APIServer.CORSOrigins[0] != "https://dashboard.example" ||
		data.APIServer.Users[0].AllowIPs[0] != "127.0.0.1" ||
		data.APIServer.Users[0].AccRoles["primary"] != "admin" {
		t.Fatal("desensitized API server config shares mutable state")
	}
	if sanitized.Accounts["primary"].Prod != nil || sanitized.Accounts["primary"].Test != nil ||
		sanitized.Accounts["primary"].APIServer != nil {
		t.Fatal("desensitized account still contains credentials")
	}
	if sanitized.Accounts["primary"].Venue != "binance" || sanitized.Markets["crypto"].Venue != "binance" {
		t.Fatal("desensitizing dropped the non-sensitive venue binding")
	}
	if sanitized.Database.Url != "" || sanitized.Database.DbType != "questdb" {
		t.Fatal("database secret was retained or non-sensitive fields were dropped")
	}
	if sanitized.APIServer.JWTSecretKey != "" || sanitized.APIServer.Users[0].Password != "" ||
		sanitized.APIServer.Users[0].AllowIPs[0] != "10.0.0.1" {
		t.Fatal("API server secret was retained or non-sensitive fields were dropped")
	}
	if model := sanitized.LLMModels["primary"]; model == nil || model.APIKey != "" || model.BaseURL != "https://llm.example" {
		t.Fatal("LLM secret was retained or non-sensitive fields were dropped")
	}
}

func TestAccountSecretUsesExplicitVenueAndEnvironment(t *testing.T) {
	account := &AccountConfig{
		Venue: "runtime",
		Prod:  &ApiSecretConfig{APIKey: "runtime-prod"}, Test: &ApiSecretConfig{APIKey: "runtime-test"},
	}
	if got := account.Secret("runtime", core.RunEnvTest).APIKey; got != "runtime-test" {
		t.Fatalf("explicit test credentials = %q, want runtime-test", got)
	}
	if got := account.Secret("runtime", core.RunEnvProd).APIKey; got != "runtime-prod" {
		t.Fatalf("explicit prod credentials = %q, want runtime-prod", got)
	}
	if got := account.Secret("legacy", core.RunEnvProd); got == nil || !reflect.DeepEqual(*got, ApiSecretConfig{}) {
		t.Fatalf("credentials leaked to another venue: %#v", got)
	}
}

func TestRuntimeAccountUpdatesDoNotRaceWithConfigDump(t *testing.T) {
	runtimeAccount := &AccountConfig{
		StakePctAmt: 42,
		RPCChannels: []map[string]interface{}{{"options": map[string]interface{}{"format": "compact"}}},
		APIServer:   &AccPwdRole{Pwd: "password", Role: "admin"},
		Venue:       "binance",
		Prod:        &ApiSecretConfig{APIKey: "key", APISecret: "secret"},
		Test:        &ApiSecretConfig{APIKey: "test-key", APISecret: "test-secret"},
	}
	runtimeAccounts := map[string]*AccountConfig{"primary": runtimeAccount}
	snapshot := &Config{Accounts: cloneAccountConfigs(runtimeAccounts)}

	snapshotAccount := snapshot.Accounts["primary"]
	if snapshotAccount == runtimeAccount || snapshotAccount.APIServer == runtimeAccount.APIServer ||
		snapshotAccount.Prod == runtimeAccount.Prod || snapshotAccount.Test == runtimeAccount.Test ||
		!reflect.DeepEqual(snapshotAccount.Prod, runtimeAccount.Prod) || !reflect.DeepEqual(snapshotAccount.Test, runtimeAccount.Test) {
		t.Fatal("config snapshot shares account secrets with runtime state")
	}
	if snapshotAccount.StakePctAmt != 0 {
		t.Fatalf("legacy config snapshot retained runtime StakePctAmt: %v", snapshotAccount.StakePctAmt)
	}
	snapshotAccount.RPCChannels[0]["options"].(map[string]interface{})["format"] = "verbose"
	if runtimeAccount.RPCChannels[0]["options"].(map[string]interface{})["format"] != "compact" {
		t.Fatal("config snapshot shares nested account RPC state")
	}

	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-done:
				return
			default:
				runtimeAccount.NoTrade = !runtimeAccount.NoTrade
				runtimeAccount.StakePctAmt++
			}
		}
	}()
	for i := 0; i < 1000; i++ {
		if _, err := snapshot.Desensitize().DumpYaml(); err != nil {
			t.Fatal(err)
		}
	}
	close(done)
	wg.Wait()
}

func TestGetLangMsgByDeterministicFallback(t *testing.T) {
	old := langMsgs
	defer func() { langMsgs = old }()
	langMsgs = map[string]map[string]string{
		"c1": {"ja-JP": "ja", "de-DE": "de", "zh-CN": "zh"},
		"c2": {"ja-JP": "ja", "de-DE": "de"},
	}
	for i := 0; i < 50; i++ {
		if got := GetLangMsgBy("fr-FR", "c1", ""); got != "zh" {
			t.Fatalf("c1 got %q", got)
		}
		if got := GetLangMsgBy("fr-FR", "c2", ""); got != "de" {
			t.Fatalf("c2 got %q", got)
		}
	}
}

func TestParseYmlConfigBTGapGuard(t *testing.T) {
	cfg, err := ParseYmlConfig([]byte("bt_gap_bars: 3\nbt_gap_min_hours: 24\n"), "")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.BTGapBars != 3 || cfg.BTGapMinHours != 24 {
		t.Fatalf("bt_gap_* not parsed: %d %v", cfg.BTGapBars, cfg.BTGapMinHours)
	}
	if cl := cfg.Clone(); cl.BTGapBars != 3 || cl.BTGapMinHours != 24 {
		t.Fatal("bt_gap_* lost on Clone")
	}
}

func TestParseYmlConfigBTSlippage(t *testing.T) {
	cfg, err := ParseYmlConfig([]byte("bt_slippage_bps: 5\n"), "")
	if err != nil || cfg.BTSlippageBps != 5 || cfg.Clone().BTSlippageBps != 5 {
		t.Fatalf("bt_slippage_bps: %v %v", cfg, err)
	}
}

func TestWarnUnknownBtKeys(t *testing.T) {
	got := warnUnknownBtKeys([]byte("bt_slippage_bps: 5\nbt_gap_bars: 3\nbt_future_knob: 1\nbt_other: 2\nname: x\n"), "t.yml")
	if len(got) != 2 || got[0] != "bt_future_knob" || got[1] != "bt_other" {
		t.Fatalf("unknown bt keys: %v", got)
	}
}

func TestFreshEquityDefaultsOnAndCloneKeepsExplicitOff(t *testing.T) {
	if !(&Config{}).FreshEquity() || !(*Config)(nil).FreshEquity() {
		t.Fatal("bt_fresh_equity must default to on")
	}
	off := false
	c := &Config{BTFreshEquity: &off}
	if c.FreshEquity() {
		t.Fatal("explicit bt_fresh_equity: false must turn it off")
	}
	if cl := c.Clone(); cl.FreshEquity() || cl.BTFreshEquity == c.BTFreshEquity {
		t.Fatal("Clone must copy the explicit off value into its own pointer")
	}
	if !(&Config{}).Clone().FreshEquity() {
		t.Fatal("Clone of an unset config stays on")
	}
}
