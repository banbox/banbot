package ui

import (
	"archive/zip"
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
	"github.com/gofiber/fiber/v2"
)

// noRequests fails the test on any request: the code under test must not touch the network.
type noRequests struct{ t *testing.T }

func (n noRequests) RoundTrip(r *http.Request) (*http.Response, error) {
	n.t.Errorf("unexpected HTTP request to %s", r.URL)
	return nil, os.ErrPermission
}

func offline(t *testing.T) Options {
	return Options{Client: &http.Client{Transport: noRequests{t}}, URL: "http://127.0.0.1:1/dist.zip"}
}

func uiZip(t *testing.T) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	w, _ := zw.Create("dist/index.html")
	_, _ = w.Write([]byte("<html></html>"))
	_ = zw.Close()
	return buf.Bytes()
}

func writeAssets(t *testing.T, dataDir, version string) {
	t.Helper()
	dir := filepath.Join(dataDir, "uidist")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(dir, "index.html"), []byte("x"), 0o644)
	_ = os.WriteFile(filepath.Join(dir, "version.txt"), []byte(version), 0o644)
}

// Without Options.Download (trade and every unattended command) missing assets are an error and nothing is requested.
func TestServeStaticAtWithoutDownloadNeverRequests(t *testing.T) {
	dataDir := t.TempDir()
	err := ServeStaticAt(fiber.New(), dataDir, "zh-CN", offline(t))
	if err == nil {
		t.Fatal("missing assets must be an error when nothing may be downloaded")
	}
	if e, ok := err.(*errs.Error); !ok || e.Code != core.ErrIOReadFail {
		t.Fatalf("error = %v, want a typed IO error naming tool install-ui", err)
	}
	// stale assets are served as they are
	writeAssets(t, dataDir, "v0.0.0-old")
	if err := ServeStaticAt(fiber.New(), dataDir, "zh-CN", offline(t)); err != nil {
		t.Fatalf("stale assets: %v", err)
	}
}

func TestInstallAtNetOffRefusesWithoutRequest(t *testing.T) {
	dataDir := t.TempDir()
	installed, err := InstallAt(dataDir, "en-US", true, offline(t))
	e, ok := err.(*errs.Error)
	if installed || !ok || e.Code != errs.CodeNetDisable {
		t.Fatalf("net-off install = %v, %v", installed, err)
	}
	if _, statErr := os.Stat(filepath.Join(dataDir, "uidist")); statErr == nil {
		t.Fatal("net-off install created the asset directory")
	}
}

func TestInstallAtDownloadsOnceAndWebDownloads(t *testing.T) {
	var hits atomic.Int32
	zipBody := uiZip(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		_, _ = w.Write(zipBody)
	}))
	defer srv.Close()
	dataDir := t.TempDir()
	opts := Options{URL: srv.URL + "/dist.zip"}
	if installed, err := InstallAt(dataDir, "en-US", false, opts); err != nil || !installed {
		t.Fatalf("install = %v, %v", installed, err)
	}
	if installed, err := InstallAt(dataDir, "en-US", false, opts); err != nil || installed || hits.Load() != 1 {
		t.Fatalf("second install = %v, %v, hits=%d", installed, err, hits.Load())
	}
	// `bot web` (Download) fetches stale assets itself
	writeAssets(t, dataDir, "v0.0.0-old")
	opts.Download = true
	if err := ServeStaticAt(fiber.New(), dataDir, "en-US", opts); err != nil || hits.Load() != 2 {
		t.Fatalf("download serve = %v, hits=%d", err, hits.Load())
	}
}

// A version.txt written by hand (`echo vX > uidist/version.txt`) ends with a newline; the local build must not be
// replaced by the downloaded release for that.
func TestServeStaticAtAcceptsTrailingNewlineInVersion(t *testing.T) {
	dataDir := t.TempDir()
	writeAssets(t, dataDir, core.UIVersion+"\n")
	opts := offline(t)
	opts.Download = true
	if err := ServeStaticAt(fiber.New(), dataDir, "en-US", opts); err != nil {
		t.Fatal(err)
	}
}
