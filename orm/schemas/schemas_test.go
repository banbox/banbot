package schemas

import "testing"

// Every reference table group of the orm packages is listed, with a step for both backends.
func TestRefStepsCoverEveryGroup(t *testing.T) {
	want := map[string]bool{"fundamentals": false, "membership": false, "instrument_name": false}
	for _, step := range RefSteps() {
		if _, ok := want[step.Name]; !ok {
			t.Fatalf("unexpected schema step %q: add it to this test", step.Name)
		}
		if step.Quest == nil || step.Pg == nil {
			t.Fatalf("schema step %q lacks a backend", step.Name)
		}
		want[step.Name] = true
	}
	for name, seen := range want {
		if !seen {
			t.Fatalf("schema step %q is not listed in RefSteps", name)
		}
	}
}
