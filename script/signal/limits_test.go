package signal

import (
	"testing"

	"github.com/banbox/banbot/script"
)

func TestKVTotalIsBounded(t *testing.T) {
	s := NewFileKVStore("")
	big := string(make([]byte, 40<<10))
	var ops []script.KVOp
	for i := range 40 {
		ops = append(ops, script.KVOp{Key: string(rune('a' + i)), Value: big})
	}
	if err := s.Apply("x", ops); err == nil {
		t.Fatal("kv grew past its total limit")
	}
	if _, ok, _ := s.Get("x", "a"); ok {
		t.Fatal("a refused write was kept")
	}
}
