package entry

import (
	"testing"

	datasource "github.com/banbox/banbot/data/source"
)

func TestRefSyncOptions(t *testing.T) {
	opts, err := refSyncOptions(RefSyncRequest{
		Groups: []string{" index:000300.SH ", ""}, GroupKinds: []string{"sector"},
		GroupParams: map[string]string{"scheme": "SW2021"},
		FX:          []string{"usd/cny", "EUR/USD@venue"}, Curves: []string{"venue:gov:cny"}, Swap: true, Bonds: true, Force: true,
	}, 1000)
	if err != nil {
		t.Fatal(err)
	}
	if len(opts.Groups) != 1 || opts.Groups[0] != "index:000300.SH" || len(opts.GroupKinds) != 1 || opts.GroupParams["scheme"] != "SW2021" {
		t.Fatalf("groups: %+v", opts)
	}
	if len(opts.FXPairs) != 2 || opts.FXPairs[0] != (datasource.RefFXPair{Base: "USD", Quote: "CNY"}) || opts.FXPairs[1] != (datasource.RefFXPair{Base: "EUR", Quote: "USD", Source: "venue"}) {
		t.Fatalf("fx: %+v", opts.FXPairs)
	}
	if len(opts.Curves) != 1 || opts.Curves[0] != (datasource.RefCurve{Source: "venue", Curve: "gov", Currency: "CNY"}) {
		t.Fatalf("curves: %+v", opts.Curves)
	}
	if !opts.SwapRates || !opts.Bonds || opts.MaxAgeMS != 1 || opts.NowMS != 1000 {
		t.Fatalf("flags: %+v", opts)
	}
	if only, err := refSyncOptions(RefSyncRequest{Bonds: true}, 1000); err != nil || !only.Bonds {
		t.Fatalf("--bonds alone is a valid request: %+v %v", only, err)
	}
	for _, bad := range []RefSyncRequest{{}, {FX: []string{"USDCNY"}}, {Curves: []string{"gov"}}} {
		if _, err := refSyncOptions(bad, 1000); err == nil {
			t.Fatalf("expected an error for %+v", bad)
		}
	}
}
