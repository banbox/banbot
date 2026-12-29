package strategy

import (
	"context"
	"testing"
)

func TestDescribeAsksTheNewProgramAfterARebuild(t *testing.T) {
	oldRebuilt, oldChild := rebuilt, describeChild
	t.Cleanup(func() { rebuilt, describeChild = oldRebuilt, oldChild })
	asked := ""
	describeChild = func(_ context.Context, name, engine string) (any, error) {
		asked = name + "/" + engine
		return "new", nil
	}
	rebuilt = func() bool { return false }
	if _, err := Describe(context.Background(), "nothing:none", "time_series"); err == nil || asked != "" {
		t.Fatalf("an unchanged program answers from its registry: %v %q", err, asked)
	}
	rebuilt = func() bool { return true }
	got, err := Describe(context.Background(), "nothing:none", "time_series")
	if err != nil || got != "new" || asked != "nothing:none/time_series" {
		t.Fatalf("got %v %v %q", got, err, asked)
	}
}
