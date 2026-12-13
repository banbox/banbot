package fcore

import (
	"fmt"
	"testing"

	fstore "github.com/banbox/banbot/factor/store"
	"github.com/banbox/banbot/orm"
)

func TestCsMeanAndCsSumBreadthReferencePoolAndValidation(t *testing.T) {
	closeNode := Field("prices", "close", "1h")
	sma3 := SMA(closeNode, 3)
	above := Gt(closeNode, sma3)
	ret1 := Return(closeNode, 1)

	plan, err := New().
		Add("mean_close", CsMean(closeNode)).
		Add("sum_close", CsSum(closeNode)).
		Add("breadth", CsMean(above)).
		Add("above_count", CsSum(above)).
		Add("mkt_ret", CsMean(ret1)).
		Compile()
	if err != nil {
		t.Fatal(err)
	}

	// 4 assets + 1 invalid asset across 4 bars:
	// Bar 1 (t=1000): [100, 100, 100, 100, nil] -> mean=100, sum=400, sma3/ret1 Warmup
	// Bar 2 (t=2000): [110, 90, 100, 100, nil]  -> ret1=[+0.1, -0.1, 0, 0] -> mkt_ret=0
	// Bar 3 (t=3000): [120, 80, 105, 95, nil]   -> sma3=[110, 90, 101.67, 98.33], above=[1, 0, 1, 0] -> breadth=0.5, count=2
	// Bar 4 (t=4000): [90, 70, 80, 80, nil]     -> sma3=[106.67, 80, 95, 91.67], above=[0, 0, 0, 0] -> breadth=0, count=0
	prices := [][]any{
		{100.0, 100.0, 100.0, 100.0, nil},
		{110.0, 90.0, 100.0, 100.0, nil},
		{120.0, 80.0, 105.0, 95.0, nil},
		{90.0, 70.0, 80.0, 80.0, nil},
	}
	var snaps []*Snapshot
	for i, row := range prices {
		snaps = append(snaps, testSnapshot(t, int64(i+1)*1000, map[int32]map[string]any{
			1: {"close": row[0]},
			2: {"close": row[1]},
			3: {"close": row[2]},
			4: {"close": row[3]},
			5: {"close": row[4]},
		}))
	}

	batch, err := plan.Batch(snaps, len(snaps))
	if err != nil {
		t.Fatal(err)
	}
	sess, err := NewSession(plan)
	if err != nil {
		t.Fatal(err)
	}
	for i, s := range snaps {
		f, err := sess.Evaluate(s)
		if err != nil {
			t.Fatal(err)
		}
		compareTechnicalFrames(t, batch[i], f, fmt.Sprintf("cs_mean_sum/%d", i))
	}

	for sid := int32(1); sid <= 4; sid++ {
		compareNumeric(t, Numeric{100, Valid}, batch[0].Values["mean_close"][sid], "bar0 mean")
		compareNumeric(t, Numeric{400, Valid}, batch[0].Values["sum_close"][sid], "bar0 sum")
		compareNumeric(t, Numeric{0, Valid}, batch[1].Values["mkt_ret"][sid], "bar1 mkt_ret")
		compareNumeric(t, Numeric{0.5, Valid}, batch[2].Values["breadth"][sid], "bar2 breadth")
		compareNumeric(t, Numeric{2, Valid}, batch[2].Values["above_count"][sid], "bar2 above_count")
		compareNumeric(t, Numeric{0, Valid}, batch[3].Values["breadth"][sid], "bar3 breadth")
		compareNumeric(t, Numeric{0, Valid}, batch[3].Values["above_count"][sid], "bar3 above_count")
	}
	if batch[2].Values["breadth"][5].Validity != Null {
		t.Fatalf("null asset should preserve Null, got %+v", batch[2].Values["breadth"][5])
	}

	// Separate Reference vs Investable pool: Reference={1,2} with values 10 and 30 (mean=20, sum=40);
	// Investable={1,2,3} where SID 3 has value 1000 (excluded from Reference fit, receives broadcast 20 and 40).
	refPlan, err := New().Add("mean", CsMean(closeNode)).Add("sum", CsSum(closeNode)).Compile()
	if err != nil {
		t.Fatal(err)
	}
	var rows []fstore.VersionRecord
	var reqs []Requirement
	for sid, val := range map[int32]float64{1: 10, 2: 30, 3: 1000} {
		rows = append(rows, Record(orm.DataSeries{Source: "prices", Sid: sid, TimeMS: 0, EndMS: 1000, TimeFrame: "1h", Closed: true, Values: map[string]any{"close": val}}, 1, 1000, 1000, "v1"))
		reqs = append(reqs, Requirement{SID: sid, Source: "prices", TimeFrame: "1h", EventTime: 1000})
	}
	refSnap, err := Freeze(SnapshotSpec{
		GridTime: 1000, DecisionTime: 1000, ReplayTime: 1000,
		Universe:         Universe{Version: "u-ref", Reference: []int32{1, 2}, Investable: []int32{1, 2, 3}, Tradable: []int32{1, 2, 3}, Evaluation: []int32{1, 2, 3}, Static: true},
		SIDMap:           map[int32]string{1: "A", 2: "B", 3: "C"},
		Schemas:          map[string]string{"prices": "s1"},
		SourceVersions:   map[string]string{"prices": "v1"},
		VisibilityPolicy: "available-at",
	}, rows, reqs)
	if err != nil {
		t.Fatal(err)
	}
	refSess, _ := NewSession(refPlan)
	refFrame, err := refSess.Evaluate(refSnap)
	if err != nil {
		t.Fatal(err)
	}
	compareNumeric(t, Numeric{20, Valid}, refFrame.Values["mean"][3], "reference mean broadcast to investable")
	compareNumeric(t, Numeric{40, Valid}, refFrame.Values["sum"][3], "reference sum broadcast to investable")

	// Rejections: scalar parameter on cs-mean/cs-sum.
	badMean := CsMean(closeNode)
	badMean.Spec.Parameters["extra"] = 1
	badSum := CsSum(closeNode)
	badSum.Spec.Parameters["extra"] = 1
	for name, bad := range map[string]*Node{
		"mean_param": badMean,
		"sum_param":  badSum,
	} {
		if _, err := New().Add("v", bad).Compile(); err == nil {
			t.Fatalf("accepted invalid node %s", name)
		}
	}
}
