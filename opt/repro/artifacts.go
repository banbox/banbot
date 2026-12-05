package repro

import (
	"bufio"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"sort"
	"strconv"
	"strings"
)

func readReport(ctx context.Context, source fs.FS, dir string) (map[string]any, error) {
	run, err := openArtifact(source, dir, "run.json")
	if err == nil {
		return readUnified(ctx, source, dir, run)
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	detailFile, err := openArtifact(source, dir, "detail.json")
	if err != nil {
		return nil, err
	}
	detail, err := readObject(ctx, detailFile)
	if err != nil {
		return nil, fmt.Errorf("detail.json: %w", err)
	}
	count, ok := detail["orderNum"].(json.Number)
	plots, hasPlots := detail["plots"].(map[string]any)
	if !ok || !hasPlots {
		return nil, errors.New("detail.json requires orderNum and plots")
	}
	labels, hasLabels := plots["labels"]
	equity, hasEquity := plots["real"]
	if !hasLabels || !hasEquity || !alignedSeries(labels, equity) {
		return nil, errors.New("detail.json requires aligned plots.labels and plots.real")
	}
	delete(detail, "outDir")
	delete(detail, "createMS")
	for _, field := range []string{"pairGrps", "enterGrps", "exitGrps", "entDatasets"} {
		if rows, ok := detail[field].([]any); ok {
			sortRecords(rows, nil)
		}
	}
	file, err := openArtifact(source, dir, "orders.csv")
	if err != nil {
		return nil, err
	}
	defer file.Close()
	orders, err := readOrders(ctx, file)
	if err != nil {
		return nil, fmt.Errorf("orders.csv: %w", err)
	}
	want, _ := canonicalNumber(strconv.Itoa(len(orders)))
	if count != want {
		return nil, errors.New("orders.csv row count does not match detail.json orderNum")
	}
	return map[string]any{"kind": "time-series", "detail": detail, "orders": orders}, nil
}

func alignedSeries(labels, equity any) bool {
	l, lok := labels.([]any)
	r, rok := equity.([]any)
	return (lok && rok && len(l) == len(r)) || (labels == nil && equity == nil)
}

var orderKeyFields = []string{"entAt", "symbol", "strategy", "timeframe", "direction", "entTag", "exitAt"}

func readOrders(ctx context.Context, file io.Reader) ([]any, error) {
	limited := &io.LimitedReader{R: file, N: maxArtifactBytes + 1}
	reader := csv.NewReader(limited)
	columns, err := reader.Read()
	if err != nil {
		return nil, err
	}
	header := make(map[string]bool, len(columns))
	for _, col := range columns {
		if col == "" || header[col] {
			return nil, fmt.Errorf("invalid column %q", col)
		}
		header[col] = true
	}
	for _, col := range []string{"symbol", "entAt", "exitAt", "strategy", "profit"} {
		if !header[col] {
			return nil, fmt.Errorf("missing column %q", col)
		}
	}
	orders := make([]any, 0)
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		row, err := reader.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		order := make(map[string]any, len(columns))
		for i, name := range columns {
			if name == "sid" {
				continue
			}
			cell := row[i]
			switch name {
			case "leverage", "entPrice", "entAmount", "entCost", "entFee", "exitPrice", "exitAmount",
				"exitGot", "exitFee", "maxPftRate", "maxDrawDown", "profitRate", "profit", "funding":
				if cell == "" {
					order[name] = nil
					continue
				}
				number, err := canonicalNumber(cell)
				if err != nil {
					return nil, fmt.Errorf("row %d column %s: %w", len(orders)+2, name, err)
				}
				order[name] = number
			default:
				order[name] = cell
			}
		}
		orders = append(orders, order)
	}
	if limited.N == 0 {
		return nil, errors.New("artifact exceeds size limit")
	}
	sortRecords(orders, orderKeyFields)
	return orders, nil
}

func sortRecords(rows []any, fields []string) {
	type keyed struct {
		key, body string
		value     any
	}
	keys := make([]keyed, len(rows))
	for i, row := range rows {
		var identity []any
		if object, ok := row.(map[string]any); ok {
			for _, field := range fields {
				identity = append(identity, object[field])
			}
		}
		key, _ := json.Marshal(identity)
		body, _ := json.Marshal(row)
		keys[i] = keyed{string(key), string(body), row}
	}
	sort.Slice(keys, func(i, j int) bool {
		a, b := keys[i], keys[j]
		if a.key != b.key {
			return a.key < b.key
		}
		return a.body < b.body
	})
	for i, k := range keys {
		rows[i] = k.value
	}
}

func readUnified(ctx context.Context, source fs.FS, dir string, run fs.File) (map[string]any, error) {
	result, err := readObject(ctx, run)
	if err != nil {
		return nil, fmt.Errorf("run.json: %w", err)
	}
	results, _ := result["Results"].([]any)
	if result["Version"] != json.Number("1") || result["Status"] != "complete" || len(results) == 0 {
		return nil, errors.New("run.json requires a complete version 1 backtest with results")
	}
	if failures, exists := result["Errors"]; exists {
		if entries, ok := failures.([]any); !ok || len(entries) != 0 {
			return nil, errors.New("run.json contains errors")
		}
	}
	for _, row := range results {
		strategy, ok := row.(map[string]any)
		if !ok || strategy["StrategyID"] == nil || strategy["Book"] == nil {
			return nil, errors.New("run.json result requires StrategyID and Book")
		}
		if unresolved, present := strategy["Unresolved"]; present && unresolved != json.Number("0") {
			return nil, errors.New("run.json contains unresolved results")
		}
		for _, key := range []string{"Manifest", "ManifestID", "StrategyHash", "MaxRawRecords", "MaxPendingEvaluations", "MaxRetainedValues"} {
			delete(strategy, key)
		}
	}
	sortRecords(results, []string{"Engine", "StrategyID", "AccountID"})
	if skipped, ok := result["skipped_pairs"].([]any); ok {
		sortRecords(skipped, nil)
	}

	file, err := openArtifact(source, dir, "events.jsonl")
	if err != nil {
		return nil, err
	}
	defer file.Close()
	events, err := readExecutionEvents(ctx, file)
	if err != nil {
		return nil, fmt.Errorf("events.jsonl: %w", err)
	}
	return map[string]any{"kind": "unified", "run": result, "events": events}, nil
}

func readExecutionEvents(ctx context.Context, file io.Reader) ([]any, error) {
	limited := &io.LimitedReader{R: file, N: maxArtifactBytes + 1}
	scanner := bufio.NewScanner(limited)
	scanner.Buffer(make([]byte, 64<<10), 4<<20)
	events := make([]any, 0)
	for line := 1; scanner.Scan(); line++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if len(strings.TrimSpace(scanner.Text())) == 0 {
			continue
		}
		var header struct{ Kind string }
		if err := json.Unmarshal(scanner.Bytes(), &header); err != nil {
			return nil, fmt.Errorf("line %d: %w", line, err)
		}
		var fields []string
		switch header.Kind {
		case "nav":
			fields = []string{"AtMS", "NAV", "Cash"}
		case "target-accepted", "allocation-accepted":
			fields = []string{"AtMS", "Book"}
		default:
			continue
		}
		event, err := decodeObject(ctx, scanner.Bytes())
		if err != nil {
			return nil, fmt.Errorf("line %d: %w", line, err)
		}
		projected := map[string]any{"Kind": header.Kind}
		for _, key := range fields {
			if value, exists := event[key]; exists {
				projected[key] = value
			} else {
				return nil, fmt.Errorf("line %d missing %s", line, key)
			}
		}
		events = append(events, projected)
	}
	if limited.N == 0 {
		return nil, errors.New("artifact exceeds size limit")
	}
	return events, scanner.Err()
}
