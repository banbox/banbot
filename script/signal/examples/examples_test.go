package examples

import (
	"testing"

	"github.com/banbox/banbot/script"
)

func TestEveryExampleCompiles(t *testing.T) {
	names := Names()
	if len(names) < 5 {
		t.Fatal(names)
	}
	for _, name := range names {
		src, err := Source(name)
		if err != nil {
			t.Fatal(err)
		}
		p, err := script.Compile(name, src, script.SlotSignal)
		if err != nil || p.Meta.Name != name {
			t.Fatal(name, err)
		}
	}
}
