package research

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"

	"github.com/banbox/banexg/utils"
)

type signalEvent struct {
	Kind      string   `json:"kind"`
	Action    string   `json:"action"`
	Status    string   `json:"status"`
	Symbol    string   `json:"symbol"`
	Strategy  string   `json:"strategy"`
	Account   string   `json:"account"`
	Direction string   `json:"direction"`
	Reason    string   `json:"reason"`
	Timeframe string   `json:"timeframe"`
	At        int64    `json:"time_ms"`
	Bar       int64    `json:"bar_ms"`
	Price     float64  `json:"price"`
	OrderIDs  []string `json:"order_ids"`
	canonical string
}

type visibilityKey struct {
	Symbol    string `json:"symbol"`
	Timeframe string `json:"timeframe"`
	Strategy  string `json:"strategy"`
	At        int64  `json:"time_ms"`
}

func (r *Run) readSignals(dir string, rec TrialRecord, w span) ([]signalEvent, string, map[string]string, error) {
	raw, err := r.evidenceFile(dir + "signals.jsonl")
	if err != nil {
		return nil, "", nil, err
	}
	s := bufio.NewScanner(bytes.NewReader(raw))
	s.Buffer(make([]byte, 4096), 1024*1024)
	var header map[string]int
	if !s.Scan() || json.Unmarshal(s.Bytes(), &header) != nil || len(header) != 1 || header["version"] != 1 {
		return nil, "", nil, fmt.Errorf("%s: unsupported signal format", rec.ID)
	}
	var events []signalEvent
	pending := make(map[visibilityKey]bool)
	for s.Scan() {
		var event signalEvent
		if err := json.Unmarshal(s.Bytes(), &event); err != nil {
			return nil, "", nil, err
		}
		if event.At < w.start || (event.Kind != "signal" && event.Kind != "fill") {
			return nil, "", nil, fmt.Errorf("%s: invalid signal or fill time", rec.ID)
		}
		if event.Kind == "signal" {
			step, err := utils.TFToSecSafe(event.Timeframe)
			if err != nil || step <= 0 || event.Bar <= 0 || event.Bar > event.At-int64(step)*1000 {
				return nil, "", nil, fmt.Errorf("%s: main bar is unclosed at signal time", rec.ID)
			}
			if len(rec.Protocol.VisibilitySources) != 0 {
				pending[visibilityKey{event.Symbol, event.Timeframe, event.Strategy, event.At}] = true
			}
		}
		event.canonical, err = canonicalJSON(s.Bytes())
		if err != nil {
			return nil, "", nil, err
		}
		events = append(events, event)
	}
	if err := s.Err(); err != nil {
		return nil, "", nil, err
	}
	visibility := make(map[string]string)
	if len(rec.Protocol.VisibilitySources) > 0 {
		policies, err := policies(rec.Config)
		if err != nil {
			return nil, "", nil, err
		}
		for _, policy := range policies {
			name, _ := policy["name"].(string)
			file := strings.ReplaceAll(name, ":", "_") + ".log"
			if !identifier.MatchString(strings.TrimSuffix(file, ".log")) {
				return nil, "", nil, fmt.Errorf("invalid visibility log name")
			}
			content, err := r.evidenceFile(dir + file)
			if err != nil {
				return nil, "", nil, err
			}
			visibility[file] = digestBytes(content)
			for line := range bytes.Lines(content) {
				trace, ok := bytes.CutPrefix(line, []byte("visibility "))
				if !ok {
					continue
				}
				var row struct {
					visibilityKey
					Inputs map[string]struct {
						Source    int64 `json:"source_ms"`
						Available int64 `json:"available_ms"`
					} `json:"inputs"`
				}
				if err := json.Unmarshal(trace, &row); err != nil {
					return nil, "", nil, err
				}
				if row.At < w.start || row.Strategy != name || len(row.Inputs) != len(rec.Protocol.VisibilitySources) {
					return nil, "", nil, fmt.Errorf("%s: invalid visibility decision", rec.ID)
				}
				for _, source := range rec.Protocol.VisibilitySources {
					t := row.Inputs[source]
					if t.Source <= 0 || t.Source > t.Available || t.Available > row.At {
						return nil, "", nil, fmt.Errorf("%s: future or missing visibility source %s", rec.ID, source)
					}
				}
				delete(pending, row.visibilityKey)
				canonical, err := canonicalJSON(trace)
				if err != nil {
					return nil, "", nil, err
				}
				events = append(events, signalEvent{Kind: "visibility", At: row.At, canonical: canonical})
			}
		}
		if len(pending) > 0 {
			return nil, "", nil, fmt.Errorf("%s: missing signal visibility trace", rec.ID)
		}
	}
	return events, digestBytes(raw), visibility, nil
}

func canonicalJSON(raw []byte) (string, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var value map[string]any
	if err := dec.Decode(&value); err != nil {
		return "", err
	}
	norm, err := json.Marshal(value)
	return string(norm), err
}

type PrefixAudit struct {
	Short    string   `json:"short"`
	Long     string   `json:"long"`
	Status   string   `json:"status"`
	Cutoff   int64    `json:"cutoff_ms_exclusive"`
	Orders   [2]int   `json:"orders_compared"`
	Marks    int      `json:"equity_marks_compared"`
	Signals  int      `json:"signal_count"`
	Fills    int      `json:"fill_count"`
	Warnings []string `json:"warnings,omitempty"`
}

func comparePrefix(p Protocol, shortID, longID string, short, long auditedTrial) PrefixAudit {
	cutoff := short.detail.End/dayMS*dayMS - dayMS
	result := PrefixAudit{Short: shortID, Long: longID, Cutoff: cutoff, Status: "mismatch"}
	overlap := func(t auditedTrial) ([][]string, [][2]float64) {
		var orders [][]string
		var marks [][2]float64
		for _, row := range t.orders {
			at, _ := timestamp(row[t.columns["exitAt"]])
			if at < cutoff {
				orders = append(orders, row)
			}
		}
		for _, mark := range t.detail.Marks {
			if mark[0] < float64(cutoff) {
				marks = append(marks, mark)
			}
		}
		return orders, marks
	}
	a, x := overlap(short)
	b, y := overlap(long)
	result.Orders, result.Marks = [2]int{len(a), len(b)}, len(x)
	if !reflect.DeepEqual(a, b) || !slices.EqualFunc(x, y, func(a, b [2]float64) bool {
		return a[0] == b[0] && near(a[1], b[1], 1e-7)
	}) {
		return result
	}
	count := func(trial auditedTrial) map[string]int {
		counter := make(map[string]int)
		for _, event := range trial.events {
			if event.At < short.detail.End {
				counter[event.Kind+"\x00"+event.canonical]++
			}
		}
		return counter
	}
	if !maps.Equal(count(short), count(long)) {
		return result
	}
	var signalEntries, fillEntries bool
	for _, event := range short.events {
		if event.At >= short.detail.End {
			continue
		}
		switch event.Kind {
		case "signal":
			result.Signals++
			signalEntries = signalEntries || event.Action == "entry"
		case "fill":
			result.Fills++
			fillEntries = fillEntries || event.Action == "entry"
		}
	}
	result.Status = "insufficient"
	if len(a) > 0 && len(x) > 1 && result.Signals > 0 && result.Fills > 0 {
		result.Status = "match"
	} else if len(a) == 0 && len(x) >= p.Rating.MinPrefixMarks {
		if signalEntries && fillEntries {
			result.Status, result.Warnings = "match", []string{"no_closed_orders_in_prefix"}
		} else if result.Signals == 0 && result.Fills == 0 && flatEquity(x) && flatEquity(y) {
			result.Status, result.Warnings = "match", []string{"no_signals_in_prefix"}
		}
	}
	return result
}

func flatEquity(marks [][2]float64) bool {
	if len(marks) < 2 || marks[0][1] <= 0 {
		return false
	}
	for _, mark := range marks[1:] {
		if mark[1] != marks[0][1] {
			return false
		}
	}
	return true
}
