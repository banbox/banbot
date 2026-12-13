package backtest

import (
	"github.com/banbox/banbot/web/workspace/devapi"
	"io"
	"mime"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"testing"

	"github.com/gofiber/fiber/v2"
)

func TestDevDownloadAttachment(t *testing.T) {
	dir := t.TempDir()
	server := newTestDevServer(dir)
	t.Cleanup(func() { server.Stop() })
	name := `research "draft".txt`
	const contents = "research output"
	if err := os.WriteFile(filepath.Join(dir, name), []byte(contents), 0600); err != nil {
		t.Fatal(err)
	}
	app := fiber.New()
	devapi.MountOps(app, server.ReportFileOps())
	response, err := app.Test(httptest.NewRequest(http.MethodGet, "/download?path="+url.QueryEscape("$/"+name), nil), -1)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil || response.StatusCode != http.StatusOK || string(body) != contents {
		t.Fatalf("download = %d %q, %v", response.StatusCode, body, err)
	}
	kind, params, err := mime.ParseMediaType(response.Header.Get("Content-Disposition"))
	if err != nil || kind != "attachment" || params["filename"] != name {
		t.Fatalf("attachment filename = %q, %v", params["filename"], err)
	}
}
