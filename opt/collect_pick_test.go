package opt

import "testing"

func TestOptSectionGroupPick(t *testing.T) {
	info := func(score float64, orders int, dirt string) *OptInfo {
		i := &OptInfo{Score: score, Dirt: dirt, BTResult: &BTResult{}}
		i.OrderNum = orders
		return i
	}
	t.Run("one side only", func(t *testing.T) {
		g := &optSectionGroup{long: info(2, 10, "long"), short: info(3, 10, "short")}
		pols, score := g.pick()
		if len(pols) != 1 || pols[0] != g.short || score != 3 {
			t.Fatalf("got %v %v", pols, score)
		}
	})
	t.Run("two side wins on large score gain", func(t *testing.T) {
		g := &optSectionGroup{long: info(2, 10, "long"), short: info(1, 10, "short"), both: info(3, 100, "")}
		pols, score := g.pick()
		if len(pols) != 1 || pols[0] != g.both || score != 3 {
			t.Fatalf("got %v %v", pols, score)
		}
	})
	t.Run("two side loses when gain needs many more orders", func(t *testing.T) {
		g := &optSectionGroup{long: info(2, 10, "long"), both: info(2.4, 30, "")}
		if pols, _ := g.pick(); pols[0] != g.long {
			t.Fatalf("expected one-sided winner, got %v", pols)
		}
	})
	t.Run("long main pair", func(t *testing.T) {
		g := &optSectionGroup{long: info(1, 10, "long"), short: info(0.5, 10, "short"), longMain: info(5, 10, "short")}
		pols, score := g.pick()
		if len(pols) != 2 || pols[0] != g.long || pols[1] != g.longMain || score != 5 {
			t.Fatalf("got %v %v", pols, score)
		}
	})
}
