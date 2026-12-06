package agent

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/mcp"
	"github.com/cloudwego/eino/components/model"
	"github.com/cloudwego/eino/schema"
)

// runUITool drives one ui_* call through a scripted model and returns what the
// model saw and whether the page was asked to execute a command.
func runUITool(t *testing.T, tool, args string, live bool, ui string) (final string, sentCmd bool, body string) {
	t.Helper()
	s := NewServer(context.Background(), &config.Config{})
	s.uiTimeout = 100 * time.Millisecond
	var names []string
	m := uiModel(tool, args, nil, &final)
	s.factory = func() (model.ToolCallingChatModel, error) { return toolCapture{scriptedModel: m, got: &names}, nil }
	app := newUIApp(s, Access{Registry: mcp.NewRegistry("test", "UTC"), Live: live})
	_, body = post(t, app, "/", uiBody(ui), "")
	return final, strings.Contains(body, "event: ui_cmd"), body
}

func TestUINavigationOpsValidateArguments(t *testing.T) {
	const caps = `,"ui":{"v":1}`
	for _, tc := range []struct {
		name, tool, args string
		live             bool
		want             string // "applied" means the command reached the page
	}{
		{"open backtest", "ui_open_page", `{"route":"backtest_item","id":"42"}`, false, "ui_timeout"},
		{"open list", "ui_open_page", `{"route":"optimize"}`, false, "ui_timeout"},
		{"backtest needs id", "ui_open_page", `{"route":"backtest_item"}`, false, "invalid_args"},
		{"backtest id numeric", "ui_open_page", `{"route":"backtest_item","id":"4x"}`, false, "invalid_args"},
		{"list takes no id", "ui_open_page", `{"route":"strategy","id":"1"}`, false, "invalid_args"},
		{"unknown route", "ui_open_page", `{"route":"https://evil.example/"}`, false, "invalid_args"},
		{"path traversal", "ui_open_page", `{"route":"../admin"}`, false, "invalid_args"},
		{"extra key", "ui_open_page", `{"route":"tasks","url":"/x"}`, false, "invalid_args"},
		{"live order", "ui_open_page", `{"route":"order","id":"7"}`, true, "ui_timeout"},
		{"live approval", "ui_open_page", `{"route":"approvals","id":"abcDEF123"}`, true, "ui_timeout"},
		{"live approval bad id", "ui_open_page", `{"route":"approvals","id":"a/b"}`, true, "invalid_args"},
		{"live research route", "ui_open_page", `{"route":"backtest_new"}`, true, "invalid_args"},
		{"research live route", "ui_open_page", `{"route":"approvals"}`, false, "invalid_args"},
		{"focus trial", "ui_focus_item", `{"kind":"opt_trial","id":"abc123def456"}`, false, "ui_timeout"},
		{"focus unknown kind", "ui_focus_item", `{"kind":"wallet","id":"1"}`, false, "invalid_args"},
		{"focus bad id", "ui_focus_item", `{"kind":"order","id":"1 OR 1"}`, true, "invalid_args"},
		{"focus on live is display only", "ui_focus_item", `{"kind":"order","id":"12"}`, true, "ui_timeout"},
		{"prefill", "ui_prefill_form", `{"form":"optimize","fields":{"trials":50,"sampler":"tpe","dry":true}}`, false, "ui_timeout"},
		{"prefill unknown form", "ui_prefill_form", `{"form":"live_order","fields":{"a":1}}`, false, "invalid_args"},
		{"prefill nested", "ui_prefill_form", `{"form":"factor","fields":{"a":{"b":1}}}`, false, "invalid_args"},
		{"prefill list", "ui_prefill_form", `{"form":"factor","fields":{"a":[1]}}`, false, "invalid_args"},
		{"prefill bad name", "ui_prefill_form", `{"form":"factor","fields":{"A b":1}}`, false, "invalid_args"},
		{"prefill empty", "ui_prefill_form", `{"form":"factor","fields":{}}`, false, "invalid_args"},
		{"prefill readonly on live", "ui_prefill_form", `{"form":"deploy","fields":{"port":1}}`, true, "readonly_live"},
		{"task panel", "ui_open_task_panel", `{}`, false, "ui_timeout"},
		{"task panel readonly on live", "ui_open_task_panel", `{}`, true, "readonly_live"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			final, sent, body := runUITool(t, tc.tool, tc.args, tc.live, caps)
			if !strings.Contains(final, tc.want) || strings.Contains(final, `"applied":true`) {
				t.Fatalf("final %s body %s", final, body)
			}
			if wantSent := tc.want == "ui_timeout"; sent != wantSent {
				t.Fatalf("command sent = %v, want %v: %s", sent, wantSent, body)
			}
		})
	}
}

func TestUINavigationDegradesWithoutSession(t *testing.T) {
	// Without a negotiated page session the tools are not offered; a stray call
	// is answered with no_ui_session and nothing reaches the page.
	for _, tool := range []string{"ui_open_page", "ui_focus_item", "ui_prefill_form", "ui_open_task_panel"} {
		final, sent, body := runUITool(t, tool, `{}`, false, "")
		if sent || !strings.Contains(final, "no_ui_session") {
			t.Fatalf("%s: final %s body %s", tool, final, body)
		}
	}
}

func TestUINavigationToolsFollowNegotiatedOpsAndLiveMode(t *testing.T) {
	names := func(caps *UICaps, live bool) string {
		var out []string
		for _, info := range uiToolInfos(caps, live) {
			out = append(out, info.Name)
		}
		return strings.Join(out, ",")
	}
	if got := names(&UICaps{Version: 1, Ops: []string{"openPage"}}, false); got != "ui_open_page" {
		t.Fatalf("negotiated ops: %s", got)
	}
	live := names(&UICaps{Version: 1}, true)
	if strings.Contains(live, "ui_prefill_form") || strings.Contains(live, "ui_open_task_panel") || strings.Contains(live, "ui_set_watchlist") ||
		!strings.Contains(live, "ui_open_page") || !strings.Contains(live, "ui_focus_item") {
		t.Fatalf("live tools: %s", live)
	}
	research := names(&UICaps{Version: 1}, false)
	for _, want := range []string{"ui_open_page", "ui_focus_item", "ui_prefill_form", "ui_open_task_panel"} {
		if !strings.Contains(research, want) {
			t.Fatalf("research tools lack %s: %s", want, research)
		}
	}
}

func TestUIToolsAreAllDisplayOnly(t *testing.T) {
	// ui_* tools only emit events and are never part of the MCP registry.
	if len(mcp.NewRegistry("test", "UTC").List(mcp.Trade)) != 0 {
		t.Fatal("fresh registry is not empty")
	}
	for _, tool := range uiTools {
		if !strings.HasPrefix(tool.Tool, "ui_") || !strings.HasPrefix(tool.Desc, "Display only") {
			t.Fatalf("%s is not marked display only: %s", tool.Tool, tool.Desc)
		}
	}
}

func capturePrompt(t *testing.T, share, live bool, pageJSON string) (status int, prompt string) {
	t.Helper()
	cfg := &config.Config{}
	s := NewServer(context.Background(), cfg)
	s.shareTradingData = share
	s.withModel(scriptedModel{next: func(_ context.Context, history []*schema.Message) (*schema.StreamReader[*schema.Message], error) {
		prompt = history[0].Content
		return schema.StreamReaderFromArray([]*schema.Message{{Role: schema.Assistant, Content: "ok"}}), nil
	}})
	app := newUIApp(s, Access{Registry: mcp.NewRegistry("test", "UTC"), Live: live, Account: "acct"})
	status, _ = post(t, app, "/", `{"messages":[{"role":"user","content":"hi"}],"context":`+pageJSON+`}`, "")
	return status, prompt
}

func TestPageContextSelectionAndDraftPrivacy(t *testing.T) {
	const page = `{"page":"/optimize","selection":{"kind":"opt_trial","id":"abc123def456"},"draft":{"kind":"backtest_yaml","summary":"stake: draft-sentinel"}}`
	// Research, sharing off: the selection is kept, the draft text is not.
	status, prompt := capturePrompt(t, false, false, page)
	if status != 200 || !strings.Contains(prompt, "abc123def456") || !strings.Contains(prompt, `"kind":"backtest_yaml"`) || strings.Contains(prompt, "draft-sentinel") {
		t.Fatalf("research without sharing: %d %s", status, prompt)
	}
	// Research, sharing on: the draft summary is visible.
	if _, prompt = capturePrompt(t, true, false, page); !strings.Contains(prompt, "draft-sentinel") {
		t.Fatalf("shared draft missing: %s", prompt)
	}
	// Live, sharing off: the whole page context is withheld, including the selection.
	const livePage = `{"page":"/dash/order","selection":{"kind":"order","id":"4242"}}`
	if _, prompt = capturePrompt(t, false, true, livePage); strings.Contains(prompt, "4242") || strings.Contains(prompt, "/dash/order") {
		t.Fatalf("live context leaked: %s", prompt)
	}
	if _, prompt = capturePrompt(t, true, true, livePage); !strings.Contains(prompt, "4242") {
		t.Fatalf("shared live selection missing: %s", prompt)
	}
}

func TestPageContextRejectsOversizedOrUnknownSelection(t *testing.T) {
	long := strings.Repeat("x", maxDraftSummary+1)
	for name, pageJSON := range map[string]string{
		"unknown kind":   `{"selection":{"kind":"password","id":"1"}}`,
		"id too long":    `{"selection":{"kind":"order","id":"` + strings.Repeat("1", maxSelectionID+1) + `"}}`,
		"id charset":     `{"selection":{"kind":"order","id":"1;drop"}}`,
		"empty id":       `{"selection":{"kind":"order","id":""}}`,
		"draft kind":     `{"draft":{"kind":"secrets","summary":"x"}}`,
		"summary length": `{"draft":{"kind":"deploy","summary":"` + long + `"}}`,
	} {
		if status, _ := capturePrompt(t, true, false, pageJSON); status != 400 {
			t.Errorf("%s accepted with status %d", name, status)
		}
	}
	if status, _ := capturePrompt(t, true, false, `{"selection":{"kind":"compare_batch","id":"12,15,19"},"draft":{"kind":"optimize","summary":"trials: 50"}}`); status != 200 {
		t.Errorf("valid context rejected: %d", status)
	}
}
