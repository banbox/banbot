package portfolio

import (
	"encoding/json"
	"testing"

	"github.com/banbox/banbot/orm/ormo"
)

// TestBotOrderPayloadLegIntent pins the engine-stated leg roles of the bot_orders payload for a spot/one-way long,
// a hedge/one-way short and an order without an exit leg.
func TestBotOrderPayloadLegIntent(t *testing.T) {
	leg := func(enter bool) *ormo.ExOrder { return &ormo.ExOrder{Enter: enter, Side: "buy"} }
	for _, tc := range []struct {
		name  string
		od    *ormo.InOutOrder
		enter string
		exit  string // "" = key absent
	}{
		{"long_closed", &ormo.InOutOrder{IOrder: &ormo.IOrder{}, Enter: leg(true), Exit: leg(false)},
			`{"is_exit":false,"reduce_only":false,"position_side":"long"}`, `{"is_exit":true,"reduce_only":true,"position_side":"long"}`},
		{"short_closed", &ormo.InOutOrder{IOrder: &ormo.IOrder{Short: true}, Enter: leg(true), Exit: leg(false)},
			`{"is_exit":false,"reduce_only":false,"position_side":"short"}`, `{"is_exit":true,"reduce_only":true,"position_side":"short"}`},
		{"short_open", &ormo.InOutOrder{IOrder: &ormo.IOrder{Short: true}, Enter: leg(true)},
			`{"is_exit":false,"reduce_only":false,"position_side":"short"}`, ""},
	} {
		raw, err := json.Marshal(NewBotOrder(tc.od, 1.5))
		if err != nil {
			t.Fatal(err)
		}
		var got map[string]json.RawMessage
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatal(err)
		}
		if string(got["enter_intent"]) != tc.enter {
			t.Fatalf("%s enter_intent %s", tc.name, got["enter_intent"])
		}
		if exit, has := got["exit_intent"]; (tc.exit == "") == has || tc.exit != "" && string(exit) != tc.exit {
			t.Fatalf("%s exit_intent %s", tc.name, exit)
		}
		if string(got["curPrice"]) != "1.5" {
			t.Fatalf("%s curPrice %s", tc.name, got["curPrice"])
		}
	}
}
