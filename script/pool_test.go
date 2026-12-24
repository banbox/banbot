package script

import (
	"context"
	"fmt"
	"runtime"
	"testing"
	"time"
)

// Every pool size must offer all its slots: the instance Compile pre-builds is idle, not in use.
func TestPoolKeepsEverySlot(t *testing.T) {
	prev := runtime.GOMAXPROCS(0)
	defer runtime.GOMAXPROCS(prev)
	for _, size := range []int{1, 2, maxPoolInstances} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			runtime.GOMAXPROCS(size)
			p := mustCompile(t, `const meta={name:'t',slot:'research'}; function run(ctx){ return {rows:[]} }`)
			if p.impl.maxPool != size {
				t.Fatalf("pool size %d, want %d", p.impl.maxPool, size)
			}
			if _, err := p.Call(context.Background(), CallInput{Timeout: 500 * time.Millisecond}, true); err != nil {
				t.Fatalf("call: %v", err)
			}
			for round := 0; round < 2; round++ {
				var held []*instance
				for i := 0; i < size; i++ {
					inst, err := p.impl.acquire(context.Background(), 200*time.Millisecond)
					if err != nil {
						t.Fatalf("round %d: slot %d of %d is not available: %v", round, i+1, size, err)
					}
					held = append(held, inst)
				}
				if _, err := p.impl.acquire(context.Background(), 20*time.Millisecond); err == nil {
					t.Fatalf("round %d: more than %d runtimes handed out", round, size)
				}
				for _, inst := range held {
					p.impl.release(inst, false)
				}
			}
		})
	}
}
