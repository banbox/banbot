package script

import (
	"context"
	"runtime"
	"testing"
	"time"
)

func signalProgram(t *testing.T, body string) *Program {
	t.Helper()
	return mustCompile(t, "const meta={name:'t',slot:'signal',capabilities:['notify']};\nfunction onBar(ctx){"+body+"}")
}

// hostile runs one bar call and requires it to fail quickly without growing the process much past the budget.
func hostile(t *testing.T, body string, within time.Duration) *ScriptError {
	t.Helper()
	p := signalProgram(t, body)
	runtime.GC()
	before := heapReserved()
	start := time.Now()
	_, err := p.Call(context.Background(), CallInput{Timeout: time.Second, Granted: []Capability{CapNotify}, State: map[string]any{}}, true)
	if err == nil {
		t.Fatalf("%s: hostile script succeeded", body)
	}
	if d := time.Since(start); d > within {
		t.Fatalf("%s: returned after %s", body, d)
	}
	if after := heapReserved(); after > before+1<<30 {
		t.Fatalf("%s: the process grew by %d MiB", body, (after-before)>>20)
	}
	return asScriptErr(t, err)
}

// heapReserved is the memory the process took from the system for its heap.
func heapReserved() uint64 {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapSys
}

func TestHostileMemory(t *testing.T) {
	defer SetHeapLimit(HeapLimit())
	SetHeapLimit(64 << 20)
	for name, body := range map[string]string{
		"doubling string": "let s='x'.repeat(4194304); for(;;) s=s+s;",
		"array growth":    "let a=[]; for(;;) a.push({k:a.length});",
		"typed concat":    "let a=[1]; for(;;) a=a.concat(a);",
		"split":           "let k=[]; for(;;) k.push('x'.repeat(4000000).split(''));",
	} {
		t.Run(name, func(t *testing.T) {
			se := hostile(t, body, 3*time.Second)
			if se.Kind != "limit" && se.Kind != "runtime" {
				t.Fatalf("kind %s: %s", se.Kind, se.Message)
			}
		})
	}
	// the pool still works after an interrupted call
	p := signalProgram(t, "ctx.notify('info','ok')")
	if _, err := p.Call(context.Background(), CallInput{Granted: []Capability{CapNotify}}, true); err != nil {
		t.Fatal(err)
	}
}

func TestHostileNative(t *testing.T) {
	for name, body := range map[string]string{
		"deep recursion":      "function f(n){return f(n+1)}; f(0);",
		"backtracking regexp": `for(;;) /^(a+)+\1b/.test('a'.repeat(40));`,
		"huge array-like":     "Array.prototype.indexOf.call({length:2**53-1},1);",
		"deep stringify":      "let o={}; for(let i=0;i<300000;i++) o={o:o}; JSON.stringify(o);",
		"exploding stringify": "let o=[]; for(let i=0;i<40;i++) o=[o,o]; JSON.stringify(o);",
		"huge parse":          "JSON.parse('['+'1,'.repeat(4000000)+'1]');",
		"host getter loop":    "for(;;){ ctx.params; ctx.state; ctx.symbol; Object.keys(ctx); }",
		"notify fields":       "ctx.notify('info','x',{big:'y'.repeat(100000)});",
	} {
		t.Run(name, func(t *testing.T) { hostile(t, body, 4*time.Second) })
	}
}

// A call abandoned in native code releases its pool slot.
func TestAbandonedCallFreesItsSlot(t *testing.T) {
	prev := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(prev)
	p := signalProgram(t, "if(ctx.stuck) Array.prototype.indexOf.call({length:2**53-1},1);")
	_, err := p.Call(context.Background(), CallInput{Timeout: 100 * time.Millisecond, Input: map[string]any{"stuck": true}}, true)
	if err == nil || asScriptErr(t, err).Kind != "timeout" {
		t.Fatal(err)
	}
	if _, err := p.Call(context.Background(), CallInput{Timeout: 500 * time.Millisecond}, true); err != nil {
		t.Fatal(err)
	}
}
