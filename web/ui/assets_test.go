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

// Pages must be revalidated on every load, so a replaced uidist is not hidden by a browser-cached page; only the
// content-hashed build output may be kept.
func TestServeStaticAtCachePolicy(t *testing.T) {
	dataDir := t.TempDir()
	writeAssets(t, dataDir, core.UIVersion)
	hashed := filepath.Join(dataDir, "uidist", "_app", "immutable", "chunks")
	if err := os.MkdirAll(hashed, 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(hashed, "a.js"), []byte("1"), 0o644)
	app := fiber.New()
	if err := ServeStaticAt(app, dataDir, "en-US", offline(t)); err != nil {
		t.Fatal(err)
	}
	for path, want := range map[string]string{
		"/":                           "no-cache",
		"/index.html":                 "no-cache",
		"/version.txt":                "no-cache",
		"/_app/immutable/chunks/a.js": "public, max-age=31536000, immutable",
	} {
		resp, err := app.Test(httptest.NewRequest(http.MethodGet, path, nil))
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s: status %d", path, resp.StatusCode)
		}
		if got := resp.Header.Get("Cache-Control"); got != want {
			t.Errorf("%s: Cache-Control = %q, want %q", path, got, want)
		}
	}
	// a conditional request of a page still carries the policy on its 304
	req := httptest.NewRequest(http.MethodGet, "/index.html", nil)
	req.Header.Set("If-Modified-Since", "Fri, 01 Jan 2100 00:00:00 GMT")
	resp, err := app.Test(req)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusNotModified || resp.Header.Get("Cache-Control") != "no-cache" {
		t.Errorf("conditional page request: status %d, Cache-Control %q", resp.StatusCode, resp.Header.Get("Cache-Control"))
	}
}
