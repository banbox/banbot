package access

import (
	"reflect"
	"slices"
	"testing"

	"github.com/banbox/banbot/strat"
)

// A strategy's OnPostApi callback learns the user name and the caller's role on the accounts whose jobs it
// receives: not the API token, not the client address, not the roles on other accounts.
func TestStratCallerCarriesNoCredentialAndOnlyAddressedAccounts(t *testing.T) {
	roles := map[string]string{"a": "trade", "b": "admin", "other": "admin"}
	jobs := map[string]map[string]*strat.StratJob{"a": {}, "b": {}}
	caller := stratCaller("alice", roles, jobs)
	if caller.User != "alice" || !reflect.DeepEqual(caller.Roles, map[string]string{"a": "trade", "b": "admin"}) {
		t.Fatalf("caller = %+v", caller)
	}
	// the callback's own copy: a strategy that edits it does not edit the user's roles
	caller.Roles["a"] = "admin"
	if roles["a"] != "trade" {
		t.Fatal("the caller record shares the user's role map")
	}
	var fields []string
	typ := reflect.TypeOf(strat.ApiCaller{})
	for i := 0; i < typ.NumField(); i++ {
		fields = append(fields, typ.Field(i).Name)
	}
	if !slices.Equal(fields, []string{"User", "Roles"}) {
		t.Fatalf("strat.ApiCaller fields = %v: a new field is handed to strategy code, keep credentials and client facts out", fields)
	}
}
