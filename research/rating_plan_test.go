package research

import "testing"

func TestGradeLetter(t *testing.T) {
	cases := []struct {
		name     string
		r        Rating
		deviated bool
		clean    bool
		want     string
	}{
		{"risk wins", Rating{Grade: "B", Risks: []string{"x"}, Reasons: []string{"y"}}, true, true, "D"},
		{"deviation cap", Rating{Grade: "B"}, true, true, "C"},
		{"reasons", Rating{Grade: "B", Reasons: []string{"y"}}, false, true, "C"},
		{"clean", Rating{Grade: "B"}, false, true, "A"},
		{"default", Rating{Grade: "B"}, false, false, "B"},
	}
	for _, c := range cases {
		if got := gradeLetter(c.r, "C", c.deviated, c.clean); got != c.want {
			t.Errorf("%s: got %s want %s", c.name, got, c.want)
		}
	}
}

func TestObjectiveValue(t *testing.T) {
	upi := 3.0
	m := TrialMetrics{UPI: &upi, Sharpe: 1.5, Return: 0.2}
	if v := objectiveValue("sharpe", m); *v != 1.5 {
		t.Fatal("sharpe")
	}
	if v := objectiveValue("return", m); *v != 0.2 {
		t.Fatal("return")
	}
	if v := objectiveValue("upi", m); v != &upi {
		t.Fatal("upi")
	}
}
