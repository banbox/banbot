package base

import (
	"bytes"
	"encoding/json"
	"mime/multipart"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/fiber/v2"
)

func TestCsvFilePathRejectsTraversal(t *testing.T) {
	for _, name := range []string{"", ".", "..", "../secret.csv", "/tmp/secret.csv", "nested/secret.csv", `nested\secret.csv`, "secret.txt"} {
		t.Run(name, func(t *testing.T) {
			if _, err := csvFilePath(t.TempDir(), name); err == nil {
				t.Fatalf("csvFilePath accepted %q", name)
			}
		})
	}

	dir := t.TempDir()
	path, err := csvFilePath(dir, "prices.CSV")
	if err != nil {
		t.Fatal(err)
	}
	if path != filepath.Join(dir, "prices.CSV") {
		t.Fatalf("path = %q", path)
	}
}

func TestCsvDataRejectsTraversal(t *testing.T) {
	app := fiber.New()
	RegApiCsvAt(app, t.TempDir(), op.FiberOptions{})
	body, err := json.Marshal(CsvDataArgs{Name: "../secret.csv", StartMS: 1, EndMS: 2, TFSecs: 1})
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest("POST", "/csv/data", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	resp, err := app.Test(req, -1)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != fiber.StatusBadRequest {
		t.Fatalf("status = %d, want %d", resp.StatusCode, fiber.StatusBadRequest)
	}
}

func TestCsvUploadRejectsBackslashPath(t *testing.T) {
	app := fiber.New()
	RegApiCsvAt(app, t.TempDir(), op.FiberOptions{})
	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	part, err := writer.CreateFormFile("file", `..\secret.csv`)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := part.Write([]byte("time,value\n1,2\n")); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest("POST", "/csv/upload", &body)
	req.Header.Set("Content-Type", writer.FormDataContentType())
	resp, err := app.Test(req, -1)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != fiber.StatusBadRequest {
		t.Fatalf("status = %d, want %d", resp.StatusCode, fiber.StatusBadRequest)
	}
}

// The list and data routes keep their wire shape ({code, data, columns, summary}) behind the operation adapter.
func TestCsvOperationsKeepWireFormat(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "csv"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "csv", "px.csv"), []byte("time,v\n1700000000000,1\n1700000060000,2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	app := fiber.New()
	RegApiCsvAt(app, dir, op.FiberOptions{})
	rsp, err := app.Test(httptest.NewRequest("GET", "/csv/list", nil), -1)
	if err != nil {
		t.Fatal(err)
	}
	var list struct {
		Code int              `json:"code"`
		Data []map[string]any `json:"data"`
	}
	if err := json.NewDecoder(rsp.Body).Decode(&list); err != nil || list.Code != 200 || len(list.Data) != 1 || list.Data[0]["name"] != "px.csv" {
		t.Fatalf("list = %+v, err %v", list, err)
	}
	body, _ := json.Marshal(CsvDataArgs{Name: "px.csv", StartMS: 1700000000000, EndMS: 1700000120000, TFSecs: 60})
	req := httptest.NewRequest("POST", "/csv/data", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rsp, err = app.Test(req, -1)
	if err != nil {
		t.Fatal(err)
	}
	var data struct {
		Code    int                  `json:"code"`
		Data    []map[string]float64 `json:"data"`
		Columns []string             `json:"columns"`
		Summary map[string]any       `json:"summary"`
	}
	if err := json.NewDecoder(rsp.Body).Decode(&data); err != nil || data.Code != 200 || len(data.Data) != 2 ||
		len(data.Columns) != 1 || data.Summary["total_rows"] != float64(2) {
		t.Fatalf("data = %+v, err %v", data, err)
	}
}

// The reply holds one row per period, so an unbounded range or period must be refused before allocating.
func TestCsvDataRejectsUnboundedRange(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "csv")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "a.csv"), []byte("time,value\n1700000000000,1\n1700000001000,2\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	h := csvHandlers{dataDir: root}
	for name, args := range map[string]CsvDataArgs{
		"huge range":      {Name: "a.csv", StartMS: 1, EndMS: 1e16, TFSecs: 1},
		"negative period": {Name: "a.csv", StartMS: 1, EndMS: 1_700_000_005_000, TFSecs: -1},
		"overflow period": {Name: "a.csv", StartMS: 1, EndMS: 1_700_000_005_000, TFSecs: 1 << 62},
		// an empty or reversed range is an error even when no row falls in it
		"end before start": {Name: "a.csv", StartMS: 1_700_000_005_000, EndMS: 1_700_000_000_000, TFSecs: 1},
		"reversed, no row": {Name: "a.csv", StartMS: 500, EndMS: 100, TFSecs: 1},
		// the width of the range does not fit int64 and wraps to a negative period count
		"wrapping range": {Name: "a.csv", StartMS: -6e18, EndMS: 6e18, TFSecs: 1},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := h.csvData(args); err == nil {
				t.Fatal("request accepted")
			}
		})
	}
}
