package config

import (
	"strings"
	"testing"

	"github.com/banbox/banbot/core"
)

// Start-up with propose.enabled or review.apply, over every environment and mode: a real or testnet run refuses
// both whatever mode says, a dry_run accepts propose.enabled and refuses review.apply unless mode is off, and
// nothing changes without them.
func TestAdviceActsStartUpMatrix(t *testing.T) {
	keys := map[string]func(*Config){
		"propose.enabled": func(c *Config) { c.AIAdvice.Propose.Enabled = true },
		"review.apply": func(c *Config) {
			c.AIAdvice.Review.Apply, c.AIAdvice.Review.Entries = true, true
		},
	}
	modes := []string{"", AdviceOff, AdviceShadow, AdvicePaper, AdviceReplay}
	for key, set := range keys {
		for _, env := range []string{"", core.RunEnvDryRun, core.RunEnvTest, core.RunEnvProd} {
			for _, mode := range modes {
				for _, on := range []bool{false, true} {
					c := adviceConfig(func(c *Config) {
						c.Env, c.AIAdvice.Mode = env, mode
						if on {
							set(c)
						}
					})
					err := c.ValidateAdviceLive()
					real := env == core.RunEnvTest || env == core.RunEnvProd
					off := mode == "" || mode == AdviceOff
					want := ""
					switch {
					case on && real:
						want = "ai_advice." + key
					case off:
					case real:
						want = "is refused with env"
					case mode == AdviceReplay:
						want = "replay is for backtests only"
					case on && key == "review.apply" && mode == AdviceShadow:
						want = "needs mode paper"
					case on && key == "review.apply":
						want = "not implemented"
					}
					if want == "" && err != nil || want != "" && (err == nil || !strings.Contains(err.Error(), want)) {
						t.Errorf("%s=%v env %q mode %q: got %v, want %q", key, on, env, mode, err, want)
					}
				}
			}
		}
	}
}

func TestAdviceProposeChecks(t *testing.T) {
	propose := func(change func(*Config)) func(*Config) {
		return func(c *Config) {
			c.AIAdvice.Propose.Enabled = true
			change(c)
		}
	}
	for _, tc := range []struct {
		name, want string
		change     func(*Config)
	}{
		{"no model", "name the llm_models entry", propose(func(c *Config) { c.AIAdvice.Model, c.AIAdvice.Posture.Source = "", PostureOff })},
		{"unknown model", "no entry", propose(func(c *Config) { c.AIAdvice.Propose.Model = "gone" })},
		{"model without key", "no api_key", propose(func(c *Config) { c.AIAdvice.Propose.Model = "nokey" })},
		{"usd budget without prices", "price_in", propose(func(c *Config) {
			usd := 1.0
			c.AIAdvice.Propose.Model, c.AIAdvice.Propose.Budget.USDPerDay = "local", &usd
		})},
		{"no name", "needs a name", propose(func(c *Config) { c.Name = "" })},
		{"deadline too long", "propose.deadline", func(c *Config) { c.AIAdvice.Propose.Deadline = "2m" }},
		{"apply without reviews", "needs mode paper and review", func(c *Config) { c.AIAdvice.Review.Apply = true }},
		{"source off alone", "leaves nothing to decide", func(c *Config) { c.AIAdvice.Posture.Source = PostureOff }},
		{"negative run calls", "propose.calls_per_run", func(c *Config) { c.AIAdvice.Propose.CallsPerRun = -1 }},
		{"negative run cost", "propose.usd_per_run", func(c *Config) { c.AIAdvice.Propose.USDPerRun = -1 }},
		{"run cost without prices", "price_in", propose(func(c *Config) {
			c.AIAdvice.Propose.Model, c.AIAdvice.Propose.USDPerRun = "local", 1
		})},
	} {
		err := adviceConfig(tc.change).ValidateAdviceLive()
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: got %v, want %q", tc.name, err, tc.want)
		}
	}
	// with something else to do the posture source may be off
	source := propose(func(c *Config) { c.AIAdvice.Posture.Source = PostureOff })
	if err := adviceConfig(source).ValidateAdviceLive(); err != nil {
		t.Errorf("source off with proposals: %v", err)
	}
}
