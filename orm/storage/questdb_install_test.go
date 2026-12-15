package storage

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
)

// noRequests is a transport that fails the test on any request: the code under test must not touch the network.
type noRequests struct{ t *testing.T }

func (n noRequests) RoundTrip(r *http.Request) (*http.Response, error) {
	n.t.Errorf("unexpected HTTP request to %s", r.URL)
	return nil, os.ErrPermission
}

// denyAllHTTP makes any request of the default client and transport fail the test.
func denyAllHTTP(t *testing.T) {
	t.Helper()
	oldTransport, oldClient := http.DefaultTransport, http.DefaultClient.Transport
	http.DefaultTransport = noRequests{t}
	http.DefaultClient.Transport = noRequests{t}
	t.Cleanup(func() { http.DefaultTransport, http.DefaultClient.Transport = oldTransport, oldClient })
}

func fakeQuestDBTarball(t *testing.T) []byte {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	body := []byte("#!/bin/sh\n")
	for _, h := range []*tar.Header{
		{Name: "questdb-test/", Typeflag: tar.TypeDir, Mode: 0755},
		{Name: "questdb-test/bin/", Typeflag: tar.TypeDir, Mode: 0755},
		{Name: "questdb-test/bin/questdb.sh", Typeflag: tar.TypeReg, Mode: 0755, Size: int64(len(body))},
	} {
		if err := tw.WriteHeader(h); err != nil {
			t.Fatal(err)
		}
		if h.Typeflag == tar.TypeReg {
			_, _ = tw.Write(body)
		}
	}
	_ = tw.Close()
	_ = gz.Close()
	return buf.Bytes()
}

func TestInstallQuestDBNetOffMakesNoRequest(t *testing.T) {
	dir := t.TempDir()
	res, err := InstallQuestDB(context.Background(), InstallOptions{
		NetOff: true, Dir: dir, URL: "http://127.0.0.1:1/q.tar.gz", Client: &http.Client{Transport: noRequests{t}},
	})
	if res != nil || err == nil || err.Code != errs.CodeNetDisable {
		t.Fatalf("net-off install = %v, %v; want a CodeNetDisable error", res, err)
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 0 {
		t.Fatalf("net-off install wrote %d entries", len(entries))
	}
}

func TestInstallQuestDBExplicitDownload(t *testing.T) {
	var hits atomic.Int32
	tarball := fakeQuestDBTarball(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		_, _ = w.Write(tarball)
	}))
	defer srv.Close()
	dir := filepath.Join(t.TempDir(), "qdb")
	res, err := InstallQuestDB(context.Background(), InstallOptions{Dir: dir, URL: srv.URL + "/q.tar.gz"})
	if err != nil || res.AlreadyInstalled || res.Method != "tarball" {
		t.Fatalf("install = %+v, %v", res, err)
	}
	if _, statErr := os.Stat(filepath.Join(dir, "bin", "questdb.sh")); statErr != nil {
		t.Fatalf("launcher not installed: %v", statErr)
	}
	// a second call leaves the installation alone and makes no request
	res, err = InstallQuestDB(context.Background(), InstallOptions{Dir: dir, URL: srv.URL + "/q.tar.gz"})
	if err != nil || !res.AlreadyInstalled || hits.Load() != 1 {
		t.Fatalf("second install = %+v, %v, hits=%d", res, err, hits.Load())
	}
}

func TestInstallQuestDBDownloadFailureIsTyped(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	defer srv.Close()
	_, err := InstallQuestDB(context.Background(), InstallOptions{Dir: t.TempDir(), URL: srv.URL})
	if err == nil || err.Code != core.ErrNetConnect {
		t.Fatalf("404 download = %v, want ErrNetConnect", err)
	}
}

func freeLoopbackPort(t *testing.T) uint16 {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return uint16(l.Addr().(*net.TCPAddr).Port)
}

// hideLocalQuestDB points HOME and PATH at empty directories so that no QuestDB is found; it skips when the
// host keeps one in a system location the test cannot hide (/opt/questdb).
func hideLocalQuestDB(t *testing.T) string {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	t.Setenv("PATH", t.TempDir())
	dataDir := t.TempDir()
	if bin, _ := qdbPaths(dataDir); bin != "" {
		t.Skipf("a QuestDB is installed on this host at %s", bin)
	}
	return dataDir
}

// A local QuestDB that is neither running nor installed is a typed error naming the explicit step, and opening the
// storage makes no network request, for the read-write open of every command.
func TestOpenStorageNeverInstallsQuestDB(t *testing.T) {
	denyAllHTTP(t)
	dataDir := hideLocalQuestDB(t)
	port := freeLoopbackPort(t)
	cfg := &config.DatabaseConfig{Url: "postgres://admin:quest@127.0.0.1:" + strconv.Itoa(int(port)) + "/qdb?sslmode=disable", DbType: "questdb"}
	for _, dbType := range []string{"questdb", ""} { // explicit and unset db_type (QuestDB assumed on an unknown port)
		cfg.DbType = dbType
		_, err := OpenStorage(context.Background(), cfg, dataDir)
		if err == nil || err.Code != core.ErrStorageBackendMissing {
			t.Fatalf("db_type=%q: OpenStorage = %v, want ErrStorageBackendMissing", dbType, err)
		}
		if msg := err.Error(); !bytes.Contains([]byte(msg), []byte("bot tool install-questdb")) {
			t.Fatalf("error does not name the install command: %s", msg)
		}
	}
	// a read-only open never starts or installs anything either
	if _, err := OpenStorage(context.Background(), cfg, dataDir, ReadOnly()); err == nil || err.Code != core.ErrDbConnFail {
		t.Fatalf("read-only open = %v, want ErrDbConnFail", err)
	}
}

func TestIsLoopbackHost(t *testing.T) {
	for host, want := range map[string]bool{"127.0.0.1": true, "localhost": true, "::1": true, "[::1]": true, "": true, "/var/run/pg": true,
		"10.0.0.5": false, "db.example.com": false, "192.0.2.1": false} {
		if got := isLoopbackHost(host); got != want {
			t.Errorf("isLoopbackHost(%q) = %v, want %v", host, got, want)
		}
	}
}

func TestInspectBackend(t *testing.T) {
	dataDir := hideLocalQuestDB(t)
	port := freeLoopbackPort(t)
	url := func(host string, port uint16) string {
		return "postgres://u:p@" + host + ":" + strconv.Itoa(int(port)) + "/db?sslmode=disable"
	}
	codes := func(r *BackendReport) map[string]bool {
		m := map[string]bool{}
		for _, p := range r.Problems {
			m[p.Code] = true
		}
		return m
	}
	t.Run("explicit questdb not installed", func(t *testing.T) {
		r := InspectBackend(&config.DatabaseConfig{Url: url("127.0.0.1", port), DbType: "questdb"}, dataDir)
		if r.Backend != "questdb" || r.Source != BackendSourceExplicit || !r.Local || !r.NeedsInstall || !codes(r)[IssueStorageBackendMissing] || codes(r)[IssueDbTypeUnset] {
			t.Fatalf("report = %+v", r)
		}
	})
	t.Run("unset db_type on 8812 resolves to questdb by port", func(t *testing.T) {
		r := InspectBackend(&config.DatabaseConfig{Url: url("127.0.0.1", 8812)}, dataDir)
		if r.Backend != "questdb" || r.Source != BackendSourcePort || !codes(r)[IssueDbTypeUnset] {
			t.Fatalf("report = %+v", r)
		}
	})
	t.Run("unset db_type on 5432 resolves to timescale and needs no install", func(t *testing.T) {
		r := InspectBackend(&config.DatabaseConfig{Url: url("127.0.0.1", 5432)}, dataDir)
		if r.Backend != "timescale" || r.NeedsInstall || codes(r)[IssueStorageBackendMissing] {
			t.Fatalf("report = %+v", r)
		}
	})
	t.Run("unset db_type on another port is assumed", func(t *testing.T) {
		r := InspectBackend(&config.DatabaseConfig{Url: url("127.0.0.1", port)}, dataDir)
		if r.Backend != "questdb" || r.Source != BackendSourceAssumed || !codes(r)[IssueStorageBackendAssumed] {
			t.Fatalf("report = %+v", r)
		}
	})
	t.Run("remote questdb is never a local install problem", func(t *testing.T) {
		r := InspectBackend(&config.DatabaseConfig{Url: url("db.example.com", 8812), DbType: "questdb"}, dataDir)
		if r.Local || r.NeedsInstall || len(r.Problems) != 0 {
			t.Fatalf("report = %+v", r)
		}
	})
	t.Run("running local questdb needs no install", func(t *testing.T) {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close()
		p := uint16(l.Addr().(*net.TCPAddr).Port)
		r := InspectBackend(&config.DatabaseConfig{Url: url("127.0.0.1", p), DbType: "questdb"}, dataDir)
		if !r.QuestDBListening || r.NeedsInstall {
			t.Fatalf("report = %+v", r)
		}
	})
	t.Run("bad type and bad url", func(t *testing.T) {
		if r := InspectBackend(&config.DatabaseConfig{Url: url("127.0.0.1", 1), DbType: "mysql"}, dataDir); !codes(r)["db_type_invalid"] {
			t.Fatalf("report = %+v", r)
		}
		if r := InspectBackend(&config.DatabaseConfig{Url: "://bad"}, dataDir); !codes(r)[IssueStorageURLInvalid] {
			t.Fatalf("report = %+v", r)
		}
	})
	t.Run("no url reports the local default and only warns", func(t *testing.T) {
		for _, db := range []*config.DatabaseConfig{nil, {}, {Url: "  "}} {
			r := InspectBackend(db, dataDir)
			// the test machine has no QuestDB (hideLocalQuestDB) and nothing on 8812 unless a developer runs one
			if r == nil || r.Backend != "questdb" || r.Source != BackendSourceLocalDefault || !r.Local || r.QuestDBInstalled {
				t.Fatalf("report = %+v", r)
			}
			if !r.QuestDBListening {
				if !r.NeedsInstall || len(r.Problems) != 1 || r.Problems[0].Code != IssueStorageLocalDefaultMissing || r.Problems[0].Code == IssueStorageBackendMissing {
					t.Fatalf("report = %+v", r)
				}
			}
			for _, p := range r.Problems {
				if strings.Contains(p.Message, "quest@") || strings.Contains(p.Message, "postgresql://") {
					t.Fatalf("problem leaks the default URL: %+v", p)
				}
			}
		}
	})
	t.Run("no url with db_type timescale reports the local timescale default", func(t *testing.T) {
		r := InspectBackend(&config.DatabaseConfig{DbType: "timescale"}, dataDir)
		if r.Backend != "timescale" || r.Source != BackendSourceLocalDefault || r.NeedsInstall || len(r.Problems) != 0 {
			t.Fatalf("report = %+v", r)
		}
		if r := InspectBackend(&config.DatabaseConfig{DbType: "mysql"}, dataDir); len(r.Problems) != 1 || r.Problems[0].Code != "db_type_invalid" {
			t.Fatalf("report = %+v", r)
		}
	})
}
