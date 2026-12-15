package preflight

import (
	"strings"
	"testing"

	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// modeVenue is a venue stand-in that declares position modes and optionally can switch them.
type modeVenue struct {
	banexg.Venue
	caps banexg.PositionModeCaps
	mode string
	set  bool
}

func (v *modeVenue) Info() *banexg.ExgInfo {
	return &banexg.ExgInfo{ID: "fake", MarketType: banexg.MarketLinear}
}
func (v *modeVenue) GetExg() *banexg.Exchange {
	return &banexg.Exchange{ExgInfo: v.Info(), PositionModes: v.caps}
}
func (v *modeVenue) FetchPositionMode(map[string]interface{}) (string, *errs.Error) {
	return v.mode, nil
}

type switchableVenue struct{ *modeVenue }

func (v switchableVenue) SetPositionMode(mode string, _ map[string]interface{}) *errs.Error {
	v.mode = mode
	return nil
}

// accountFake is a linear venue session with a configurable access report and declared position modes.
type accountFake struct {
	banexg.Venue
	access *banexg.AccountAccess
	caps   banexg.PositionModeCaps
}

func (f *accountFake) Info() *banexg.ExgInfo {
	return &banexg.ExgInfo{ID: "fake", MarketType: banexg.MarketLinear}
}
func (f *accountFake) GetExg() *banexg.Exchange {
	return &banexg.Exchange{ExgInfo: f.Info(), PositionModes: f.caps}
}
func (f *accountFake) FetchBalance(map[string]interface{}) (*banexg.Balances, *errs.Error) {
	return &banexg.Balances{}, nil
}
func (f *accountFake) FetchAccountAccess(map[string]interface{}) (*banexg.AccountAccess, *errs.Error) {
	return f.access, nil
}
func (f *accountFake) FetchPositions([]string, map[string]interface{}) ([]*banexg.Position, *errs.Error) {
	return nil, nil
}

// The policy verdict is one function for every path: the same inputs give the same issue code on the embedded start,
// the Hub registration and `tool check-account`.
func TestEvaluatePositionModeMatrix(t *testing.T) {
	hedgeCaps := banexg.PositionModeCaps{Hedge: true, SwitchNeedsFlat: true, SwitchNeedsNoOrders: true}
	cases := []struct {
		name, policy, reported string
		caps                   banexg.PositionModeCaps
		applies                bool
		code, effective        string
	}{
		{"default oneway on a one-way account", "", banexg.PosModeOneWay, hedgeCaps, true, "", banexg.PosModeOneWay},
		{"oneway policy on a hedge account", "oneway", banexg.PosModeHedge, hedgeCaps, true, IssueModeMismatch, ""},
		{"hedge policy on a one-way account", "hedge", banexg.PosModeOneWay, hedgeCaps, true, IssueModeMismatch, ""},
		{"hedge policy on a hedge account", "hedge", banexg.PosModeHedge, hedgeCaps, true, "", banexg.PosModeHedge},
		{"auto on a hedge account", "auto", banexg.PosModeHedge, hedgeCaps, true, "", banexg.PosModeHedge},
		{"auto on a one-way account", "auto", banexg.PosModeOneWay, hedgeCaps, true, "", banexg.PosModeOneWay},
		{"hedge account on a venue that does not trade hedge", "auto", banexg.PosModeHedge, banexg.PositionModeCaps{}, true, IssueModeUnsupported, ""},
		{"hedge policy on a venue that does not trade hedge", "hedge", banexg.PosModeOneWay, banexg.PositionModeCaps{}, true, IssueModeUnsupported, ""},
		{"unknown mode on a hedge-capable venue fails closed", "oneway", "", hedgeCaps, true, IssueModeUnknown, ""},
		{"a venue without position modes is not checked", "oneway", "", banexg.PositionModeCaps{}, false, "", ""},
		{"aliases normalize", "one-way", banexg.PosModeOneWay, hedgeCaps, true, "", banexg.PosModeOneWay},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := EvaluatePositionMode(c.policy, c.reported, &modeVenue{caps: c.caps})
			if got.Applies != c.applies || got.Effective != c.effective {
				t.Fatalf("%+v", got)
			}
			code := ""
			if got.Issue != nil {
				code = got.Issue.Code
				if got.Issue.Message == "" || got.Issue.Policy == "" {
					t.Fatalf("an issue states the policy and says what to do: %+v", got.Issue)
				}
			}
			if code != c.code {
				t.Fatalf("issue %q, want %q (%+v)", code, c.code, got.Issue)
			}
		})
	}
}

// A mismatch names how to switch: the Dashboard action and the command, and what the venue needs; a venue that cannot
// switch says to use the exchange settings.
func TestPositionModeIssuePointsToTheSwitch(t *testing.T) {
	caps := banexg.PositionModeCaps{Hedge: true, SwitchNeedsFlat: true, SwitchNeedsNoOrders: true}
	got := EvaluatePositionMode("oneway", banexg.PosModeHedge, switchableVenue{&modeVenue{caps: caps}})
	if got.Issue == nil || !got.Issue.Switchable || got.Issue.SwitchTo != banexg.PosModeOneWay {
		t.Fatalf("%+v", got.Issue)
	}
	for _, want := range []string{"Dashboard", "position-mode", "no open positions and no open orders"} {
		if !strings.Contains(got.Issue.Message, want) {
			t.Fatalf("message %q lacks %q", got.Issue.Message, want)
		}
	}
	plain := EvaluatePositionMode("oneway", banexg.PosModeHedge, &modeVenue{caps: caps})
	if plain.Issue == nil || plain.Issue.Switchable || !strings.Contains(plain.Issue.Message, "exchange's own settings") {
		t.Fatalf("%+v", plain.Issue)
	}
}

// CheckAccount reports the issue on its report and in Errors, so a start gate and check-account fail identically.
func TestCheckAccountAppliesThePositionPolicy(t *testing.T) {
	caps := banexg.PositionModeCaps{Hedge: true}
	hedge := &accountFake{access: &banexg.AccountAccess{TradeKnown: true, TradeAllowed: true, PosMode: banexg.PosModeHedge}, caps: caps}
	for policy, wantCode := range map[string]string{"": IssueModeMismatch, "oneway": IssueModeMismatch, "hedge": "", "auto": ""} {
		report := CheckAccount(hedge, "acc", nil, nil, false, policy)
		code := ""
		if report.PositionIssue != nil {
			code = report.PositionIssue.Code
		}
		if code != wantCode {
			t.Fatalf("policy %q: issue %q, want %q", policy, code, wantCode)
		}
		failed := false
		for _, e := range report.Errors {
			failed = failed || strings.Contains(e, "["+IssueModeMismatch+"]")
		}
		if failed != (wantCode != "") {
			t.Fatalf("policy %q: errors %v", policy, report.Errors)
		}
	}
}
