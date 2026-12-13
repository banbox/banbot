package trial

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestAppendReadLenientAndStrictTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "x.trials.jsonl")
	if _, err := Lines(path, false); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing file: %v", err)
	}
	score := 1.5
	for _, id := range []string{"a", "b"} {
		if err := Append(path, Record{ID: id, Status: "ok", Params: map[string]float64{"n": 2}, Score: &score}, AppendOptions{Mode: 0600}); err != nil {
			t.Fatal(err)
		}
	}
	if info, _ := os.Stat(path); info.Mode().Perm() != 0600 {
		t.Fatalf("mode %v", info.Mode())
	}
	rows, err := Read[Record](path, true)
	if err != nil || len(rows) != 2 || rows[1].ID != "b" || *rows[0].Score != 1.5 {
		t.Fatalf("rows %+v err %v", rows, err)
	}
	f, _ := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	f.WriteString(`{"id":"c","stat`) // writer still running
	f.Close()
	if rows, err = Read[Record](path, false); err != nil || len(rows) != 2 {
		t.Fatalf("lenient read must ignore the partial tail: %d %v", len(rows), err)
	}
	if _, err = Read[Record](path, true); !errors.Is(err, ErrUnterminated) {
		t.Fatalf("strict read must keep the evidence: %v", err)
	}
}

func TestRecordReadsOldWorkbenchRowsAndKeepsWireKeys(t *testing.T) {
	old := `{"id":"t1","group":"1 · s","start_ms":1,"end_ms":2,"status":"ok","params":{"fast":3},"score":0.5,` +
		`"metrics":{"return":0.1,"drawdown":null,"orders":12,"sharpe":null,"ulcer":0.2},"batch":1,"seq":2,"section":"s","detail":"d/t1.json"}`
	var r Record
	if err := json.Unmarshal([]byte(old), &r); err != nil {
		t.Fatal(err)
	}
	if r.Metrics.Orders != 12 || r.Metrics.Drawdown != nil || *r.Metrics.Ulcer != 0.2 || r.Seq != 2 {
		t.Fatalf("decoded %+v %+v", r, r.Metrics)
	}
	out, _ := json.Marshal(r)
	for _, key := range []string{`"drawdown":null`, `"orders":12`, `"section":"s"`, `"detail":"d/t1.json"`} {
		if !strings.Contains(string(out), key) {
			t.Fatalf("%s missing from %s", key, out)
		}
	}
	if strings.Contains(string(out), "extra") || strings.Contains(string(out), "out_of_sample") {
		t.Fatalf("empty extension fields must stay off the wire: %s", out)
	}
}
