package editor

import (
	"context"
	"encoding/json"
	"testing"
)

// The UI treats a missing items list as a failed refresh, so an empty project must encode as [].
func TestTreeOfEmptyProjectIsEmptyList(t *testing.T) {
	dir := t.TempDir()
	project := &Project{StrategyDir: func() string { return dir }}
	out, err := project.TreeOf(context.Background(), struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	body, _ := json.Marshal(out)
	if string(body) != `{"items":[]}` {
		t.Fatalf("tree = %s", body)
	}
}
