package migrate

import (
	"strings"
	"testing"
)

// The OnPostApi callback takes *strat.ApiCaller: the parameter type is rewritten, AccRoles becomes Roles (with a
// review note: it lists only the accounts of the callback's jobs), and the fields that are gone (the token and
// the client address) are manual sites.
func TestApiClientBecomesApiCaller(t *testing.T) {
	const src = `package p

import (
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/strat"
)

var _ = &strat.TradeStrat{
	OnPostApi: func(client *core.ApiClient, msg map[string]interface{}, jobs map[string]map[string]*strat.StratJob) error {
		_ = client.User
		_ = client.AccRoles["a"]
		_ = client.Token
		_ = client.IP
		return nil
	},
}
`
	out, res, err := MigrateSource("p.go", []byte(src))
	if err != nil {
		t.Fatal(err)
	}
	text := string(out)
	if !strings.Contains(text, "func(client *strat.ApiCaller, msg") || strings.Contains(text, "core.ApiClient") || strings.Contains(text, `"github.com/banbox/banbot/core"`) {
		t.Fatalf("the parameter type was not rewritten or the core import stayed:\n%s", text)
	}
	if !strings.Contains(text, `client.Roles["a"]`) || !strings.Contains(text, "client.User") {
		t.Fatalf("AccRoles -> Roles:\n%s", text)
	}
	manual := 0
	for _, it := range res.Skipped {
		if it.Rule == RuleManualSite && strings.Contains(it.Reason, "ApiCaller") {
			manual++
		}
		if it.Rule == RuleOutsideSet {
			t.Fatalf("still outside the stable set: %+v", it)
		}
	}
	if manual != 2 {
		t.Fatalf("Token and IP must be manual sites, got %+v", res.Skipped)
	}
	review := false
	for _, it := range res.Review {
		review = review || strings.Contains(it.Reason, "Roles")
	}
	if !review {
		t.Fatalf("AccRoles -> Roles needs a review note, got %+v", res.Review)
	}
}
