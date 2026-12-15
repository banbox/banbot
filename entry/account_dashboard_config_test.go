package entry

import (
	"slices"
	"testing"

	"github.com/banbox/banbot/config"
)

func dashboardTestRoot(enable bool, accounts ...string) *config.Config {
	root := &config.Config{
		Accounts: map[string]*config.AccountConfig{},
		APIServer: &config.APIServerConfig{
			Enable:       enable,
			BindIPAddr:   "127.0.0.1",
			Port:         8001,
			Verbosity:    "info",
			JWTSecretKey: "secret",
			CORSOrigins:  []string{"http://a", "http://b"},
			Users:        []*config.UserConfig{{Username: "u1"}, {Username: "u2"}},
		},
	}
	for _, a := range accounts {
		root.Accounts[a] = &config.AccountConfig{}
	}
	return root
}

func TestAccountDashboardConfigNilCases(t *testing.T) {
	if accountDashboardConfig(nil, "a") != nil {
		t.Fatal("nil root must return nil")
	}
	if accountDashboardConfig(&config.Config{}, "a") != nil {
		t.Fatal("nil APIServer must return nil")
	}
	if accountDashboardConfig(dashboardTestRoot(false, "a"), "a") != nil {
		t.Fatal("disabled APIServer must return nil")
	}
}

func TestAccountDashboardConfigSingleAccountReturnsIndependentCopy(t *testing.T) {
	root := dashboardTestRoot(true, "a")
	got := accountDashboardConfig(root, "a")
	if got == nil {
		t.Fatal("expected config for single account")
	}
	if got == root.APIServer {
		t.Fatal("must return a distinct copy")
	}
	if got.Enable != true || got.BindIPAddr != "127.0.0.1" || got.Port != 8001 ||
		got.Verbosity != "info" || got.JWTSecretKey != "secret" ||
		!slices.Equal(got.CORSOrigins, root.APIServer.CORSOrigins) ||
		len(got.Users) != 2 || got.Users[0].Username != "u1" || got.Users[1].Username != "u2" {
		t.Fatalf("copy fields differ: %+v", got)
	}
	got.Port = 9
	got.CORSOrigins[0] = "changed"
	got.CORSOrigins = append(got.CORSOrigins, "x")
	got.Users[0] = &config.UserConfig{Username: "changed"}
	got.Users = got.Users[:1]
	orig := root.APIServer
	if orig.Port != 8001 || len(orig.CORSOrigins) != 2 || orig.CORSOrigins[0] != "http://a" ||
		len(orig.Users) != 2 || orig.Users[0].Username != "u1" {
		t.Fatalf("mutating the copy changed the original: %+v", orig)
	}
}

// Several accounts each get their own copy of the section: the robots attach to one shared server.
func TestAccountDashboardConfigMultipleAccountsEachGetACopy(t *testing.T) {
	root := dashboardTestRoot(true, "a", "b")
	a, b := accountDashboardConfig(root, "a"), accountDashboardConfig(root, "b")
	if a == nil || b == nil || a == b || a.Port != 8001 || b.Port != 8001 {
		t.Fatalf("copies = %v, %v", a, b)
	}
	a.Users[0] = &config.UserConfig{Username: "changed"}
	if b.Users[0].Username != "u1" || root.APIServer.Users[0].Username != "u1" {
		t.Fatal("a copy aliases another account's users")
	}
}

func TestDashboardProcessViewHoldsTheRunsAccounts(t *testing.T) {
	root := dashboardTestRoot(true, "a", "b", "c")
	root.Name = "bot"
	view := dashboardProcessView(root, []string{"a", "c"}, "a")
	if view.Name != "bot" || len(view.Accounts) != 2 || view.Accounts["a"] == nil || view.Accounts["c"] == nil ||
		view.APIServer == nil || view.APIServer == root.APIServer || len(view.APIServer.Users) != 2 {
		t.Fatalf("view = %+v", view)
	}
	if solo := dashboardProcessView(root, nil, "b"); len(solo.Accounts) != 1 || solo.Accounts["b"] == nil {
		t.Fatalf("a run without a plan serves the robot's account: %+v", solo.Accounts)
	}
	if dashboardProcessView(nil, nil, "a") != nil {
		t.Fatal("nil root must give a nil view")
	}
}

// Pins current behaviour: Config.CloneForRun does not carry APIServer. This is why
// accountDashboardConfig must read APIServer from the root config instead of
// from a cloned per-account config. If CloneForRun starts copying APIServer, this
// test may be updated and the helper reconsidered.
func TestConfigCloneDoesNotCarryAPIServerPinsCurrentBehavior(t *testing.T) {
	cfg := dashboardTestRoot(true, "a")
	if cfg.CloneForRun().APIServer != nil {
		t.Fatal("Config.CloneForRun now carries APIServer; revisit accountDashboardConfig")
	}
}

// The robots of one run share one dashboard server: the first account to ask creates it, the others get the same.
func TestDashboardServerIsSharedAcrossAccountsOfASession(t *testing.T) {
	root := dashboardTestRoot(true, "a", "b")
	spec := config.NewSpec(root)
	session := &explicitEntrySession{dashAccounts: []string{"a", "b"}}
	first, second := session.dashboardServer(spec, "a"), session.dashboardServer(spec, "b")
	if first == nil || first != second {
		t.Fatalf("servers = %p, %p; want one shared server", first, second)
	}
	other := (&explicitEntrySession{}).dashboardServer(spec, "a")
	if other == first {
		t.Fatal("two sessions share a server")
	}
	session.close() // stops the server; a never-attached server stops cleanly
}
