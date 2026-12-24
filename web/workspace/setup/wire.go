package setup

import (
	"context"

	"github.com/banbox/banbot/config"
	bdata "github.com/banbox/banbot/data"
	"github.com/banbox/banbot/web/workspace/fail"
)

// OKOut is the reply of an action that only reports success.
type OKOut struct {
	OK bool `json:"ok"`
}

// ModeOut tells whether the server runs in setup-only mode.
type ModeOut struct {
	SetupOnly   bool   `json:"setup_only"`
	SetupReason string `json:"setup_reason,omitempty"`
}

// ConfigIn selects the account and market of the structured form.
type ConfigIn struct {
	Account string `json:"account,omitempty" query:"account" jsonschema:"Account to show; default: the first configured account"`
	Market  string `json:"market,omitempty" query:"market" jsonschema:"Market label to show; default: the first configured market"`
}

// YAMLIn names one workspace YAML file.
type YAMLIn struct {
	File string `json:"file" query:"file" validate:"required,oneof=base local" jsonschema:"base (config.yml) or local (config.local.yml)"`
}

// ApplyIn is the agent form of a YAML save: it needs the confirmation of the user and an idempotency key.
type ApplyIn struct {
	SaveYAMLIn
	Confirm   bool   `json:"confirm,omitempty" jsonschema:"Rejected from MCP clients; only the built-in assistant sets it after the user agreed"`
	ConfirmID string `json:"confirm_id,omitempty" validate:"max=64" jsonschema:"ID of the confirmation the user approved in the Web UI"`
	Key       string `json:"idempotency_key" validate:"max=128"`
}

// TestIn is the agent form of a connection check of the stored configuration.
type TestIn struct {
	Target string `json:"target" validate:"required,oneof=database market" jsonschema:"database or market"`
	Market string `json:"market,omitempty" validate:"max=64" jsonschema:"market target only: label under markets; omit to check the first configured market"`
}

// UseRuntime takes the running configuration and storage from the data runtime (nil: none, as on a setup-only server).
func (d *Deps) UseRuntime(rt *bdata.RuntimeDeps) {
	if rt == nil {
		return
	}
	d.Storage = rt.Storage
	d.Running = func() *config.Config {
		if rt.Config == nil {
			return nil
		}
		return rt.Config.View()
	}
}

// TestStored checks the database or a market of the stored configuration (the first market when none is named).
func (s *Service) TestStored(ctx context.Context, in TestIn) error {
	changes := map[string]any{}
	if in.Target == "market" && in.Market != "" {
		changes["market.label"] = in.Market
	}
	draft, err := s.LoadDraft()
	if err != nil {
		return &fail.Error{Stage: "lookup", Field: "config", Reason: fail.Bounded(err.Error())}
	}
	return s.Test(ctx, ChangeRequest{Digest: draft.Digest(), Changes: changes, Target: in.Target})
}
