package tool

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/banbox/banbot/notify"
	"io"
	"os"
	"strings"
	"time"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/config"
	rpc "github.com/banbox/banbot/notify/channel"
	agentmodel "github.com/banbox/banbot/web/agent/model"
	"github.com/banbox/banbot/web/inspect"
	"github.com/cloudwego/eino/schema"
	"github.com/spf13/cobra"
	"gopkg.in/yaml.v3"
)

const inspectMsgType = "inspection"

func NewInspect() *cobra.Command {
	var configPath, servicesPath, summaryModel string
	var once bool
	var envFlag cmdkit.EnvFlag
	cmd := &cobra.Command{
		Use: "inspect", Short: "poll read-only live dashboard diagnostics",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			raw, err := readInspectConfig(configPath)
			if err != nil {
				return err
			}
			cfg, err := inspect.Parse(raw)
			if err != nil {
				return err
			}
			services, err := loadInspectServices(servicesPath, envFlag.Env())
			if err != nil {
				return err
			}
			summarize, err := inspectSummarizer(services, summaryModel, envFlag.Env())
			if err != nil {
				return err
			}
			options := inspect.Options{
				Summarize: summarize,
				OnError:   func(err error) { fmt.Fprintln(cmd.ErrOrStderr(), err) },
			}
			if !once {
				notify, closeNotify, err := inspectNotifications(services)
				if err != nil {
					return err
				}
				defer closeNotify()
				options.Notify = notify
			}
			runner, err := inspect.NewRunner(cfg, options)
			if err != nil {
				return err
			}
			return runner.Run(cmd.Context(), once)
		},
	}
	cmd.Flags().StringVar(&configPath, "config", "", "path to the inspector YAML")
	envFlag.Bind(cmd.Flags())
	cmd.Flags().StringVar(&servicesPath, "services-config", "", "optional isolated RPC channel and model YAML")
	cmd.Flags().StringVar(&summaryModel, "summary-model", "", "optional model for summarizing finding counts")
	cmd.Flags().BoolVar(&once, "once", false, "take one snapshot per target without sending notifications")
	_ = cmd.MarkFlagRequired("config")
	return cmd
}

func readInspectConfig(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, errors.New("cannot open inspector configuration")
	}
	defer f.Close()
	const maxConfigBytes = 256 << 10
	raw, err := io.ReadAll(io.LimitReader(f, maxConfigBytes+1))
	if err != nil || len(raw) > maxConfigBytes {
		return nil, errors.New("cannot read inspector configuration or file exceeds 256 KiB")
	}
	return raw, nil
}

type inspectServices struct {
	RPCChannels map[string]map[string]any         `yaml:"rpc_channels"`
	Mail        *config.MailConfig                `yaml:"mail"`
	LLMModels   map[string]*config.LLMModelConfig `yaml:"llm_models"`
}

func loadInspectServices(path string, env config.EnvPolicy) (*config.Config, error) {
	cfg := &config.Config{Name: "Banbot Inspector"}
	if path == "" {
		return cfg, nil
	}
	raw, err := readInspectConfig(path)
	if err != nil {
		return nil, err
	}
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	var services inspectServices
	if dec.Decode(&services) != nil || dec.Decode(new(any)) != io.EOF {
		return nil, errors.New("invalid inspector services YAML or setting")
	}
	cfg.RPCChannels, cfg.Mail, cfg.LLMModels = services.RPCChannels, services.Mail, services.LLMModels
	for _, channel := range cfg.RPCChannels {
		config.SubstituteEnvValue(channel, env)
		kind, _ := channel["type"].(string)
		switch kind {
		case "wework":
			if !inspectStringsPresent(channel, "corp_id", "corp_secret", "agent_id") {
				return nil, errors.New("inspector WeWork channel requires corp_id, corp_secret and agent_id")
			}
		case "mail", "email":
			if cfg.Mail == nil || !cfg.Mail.Enable || !inspectStringsPresent(channel, "touser") {
				return nil, errors.New("inspector email channel requires mail configuration and touser")
			}
		default:
			return nil, errors.New("inspector notifications support WeWork and email channels")
		}
		// The transport session handles delivery and retries. Use the existing
		// channel filter for all inspector notifications from this process.
		channel["msg_types"] = []string{inspectMsgType}
	}
	if cfg.Mail != nil {
		cfg.Mail.Username = config.SubstituteEnvVars(cfg.Mail.Username, env)
		cfg.Mail.Password = config.SubstituteEnvVars(cfg.Mail.Password, env)
	}
	cfg.Webhook = map[string]map[string]string{inspectMsgType: {
		"content": "Banbot inspection: {node} / {account}\nSnapshot: {snapshot_at}\n{finding}: {count}\n{link}",
	}}
	return cfg, nil
}

func inspectStringsPresent(channel map[string]any, keys ...string) bool {
	for _, key := range keys {
		if value, ok := channel[key].(string); !ok || strings.TrimSpace(value) == "" {
			return false
		}
	}
	return true
}

func inspectNotifications(cfg *config.Config) (func(inspect.Alert), func(), error) {
	if len(cfg.RPCChannels) == 0 {
		return nil, func() {}, nil
	}
	session := rpc.NewSession(config.NewSpec(cfg), nil)
	ctx := context.Background()
	if err := session.Start(ctx); err != nil {
		return nil, func() {}, errors.New("cannot start inspector notification channels")
	}
	return func(alert inspect.Alert) {
		_ = session.Notify(ctx, notify.FromMap(map[string]any{
			"type": inspectMsgType, "node": alert.Node, "account": alert.Account,
			"snapshot_at": alert.SnapshotAt.Format(time.RFC3339), "finding": alert.Code,
			"count": alert.Count, "link": alert.Link,
		}))
	}, session.Close, nil
}

func inspectSummarizer(cfg *config.Config, name string, env config.EnvPolicy) (func(context.Context, []inspect.Finding) string, error) {
	if name == "" {
		return nil, nil
	}
	// Reuse the selected model's existing data-sharing opt-in.
	if err := config.ResolveLLMModels(cfg.LLMModels); err != nil {
		return nil, errors.New("invalid inspector model configuration")
	}
	selected := cfg.LLMModels[name]
	if selected == nil || !selected.AgentShareTradingData {
		return nil, errors.New("inspector summary requires agent_share_trading_data on the selected model")
	}
	selected.APIKey = config.SubstituteEnvVars(selected.APIKey, env)
	model, err := agentmodel.NewToolCallingChatModel(selected)
	if err != nil {
		return nil, errors.New("cannot initialize inspector summary model")
	}
	return func(ctx context.Context, findings []inspect.Finding) string {
		type count struct {
			Code  string `json:"code"`
			Count int    `json:"count"`
		}
		input := make([]count, 0, len(findings))
		for _, finding := range findings {
			input = append(input, count{finding.Code, finding.Count})
		}
		raw, _ := json.Marshal(input)
		if selected.Timeout > 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, time.Duration(selected.Timeout)*time.Second)
			defer cancel()
		}
		msg, err := model.Generate(ctx, []*schema.Message{
			schema.SystemMessage("Summarize these inspection findings in one short sentence. Use only the supplied rule codes and counts."),
			schema.UserMessage(string(raw)),
		})
		if err != nil || msg == nil || len(msg.Content) > 1024 || len(msg.ToolCalls) != 0 {
			return ""
		}
		return strings.TrimSpace(msg.Content)
	}, nil
}
