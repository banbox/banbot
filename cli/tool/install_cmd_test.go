package tool

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/web/ui"
	"github.com/banbox/banexg/errs"
)

type failTransport struct{ t *testing.T }

func (f failTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	f.t.Errorf("unexpected HTTP request to %s", r.URL)
	return nil, os.ErrPermission
}

func TestInstallQuestDBNetOffNeverRequests(t *testing.T) {
	cmd := newInstallQuestDB(storage.InstallOptions{Dir: t.TempDir(), URL: "http://127.0.0.1:1/q.tar.gz", Client: &http.Client{Transport: failTransport{t}}})
	cmd.SilenceUsage, cmd.SilenceErrors = true, true
	cmd.SetArgs([]string{"--net-off"})
	err := cmd.Execute()
	var e *errs.Error
	if err == nil || !asErrs(err, &e) || e.Code != errs.CodeNetDisable {
		t.Fatalf("err = %v, want a net-disabled error", err)
	}
	if code := cmdkit.CodeOf(e.Code); code != "net_error" {
		t.Fatalf("fatal code = %q, want net_error", code)
	}
}

func asErrs(err error, target **errs.Error) bool {
	e, ok := err.(*errs.Error)
	if ok {
		*target = e
	}
	return ok
}

func TestInstallQuestDBCommandInstallsFromTheGivenURL(t *testing.T) {
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	body := []byte("#!/bin/sh\n")
	_ = tw.WriteHeader(&tar.Header{Name: "questdb-x/bin/questdb.sh", Typeflag: tar.TypeReg, Mode: 0755, Size: int64(len(body))})
	_, _ = tw.Write(body)
	_ = tw.Close()
	_ = gz.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(buf.Bytes()) }))
	defer srv.Close()
	dir := filepath.Join(t.TempDir(), "qdb")
	cmd := newInstallQuestDB(storage.InstallOptions{Dir: dir, URL: srv.URL})
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetArgs(nil)
	if err := cmd.Execute(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "bin", "questdb.sh")); err != nil || !strings.Contains(out.String(), "installed") {
		t.Fatalf("install result: %v / %q", err, out.String())
	}
}

func TestInstallUINetOffNeverRequests(t *testing.T) {
	dir := t.TempDir()
	cmd := newInstallUI(ui.Options{URL: "http://127.0.0.1:1/dist.zip", Client: &http.Client{Transport: failTransport{t}}})
	cmd.SilenceUsage, cmd.SilenceErrors = true, true
	cmd.SetArgs([]string{"--net-off", "--datadir", dir})
	err := cmd.Execute()
	var e *errs.Error
	if err == nil || !asErrs(err, &e) || e.Code != errs.CodeNetDisable {
		t.Fatalf("err = %v, want a net-disabled error", err)
	}
}

func TestStorageBackendMissingIsClassified(t *testing.T) {
	err := storage.BackendMissingError(8812)
	if cmdkit.CodeOf(err.Code) != "storage_backend_missing" || cmdkit.ExitStatusOf("storage_backend_missing") != cmdkit.ExitStorageMissing {
		t.Fatalf("code=%q exit=%d", cmdkit.CodeOf(err.Code), cmdkit.ExitStatusOf("storage_backend_missing"))
	}
	if core.ErrStorageBackendMissing != err.Code {
		t.Fatal("wrong code")
	}
}

// validate-config reports the backend an unset db_type resolves to and warns when a local QuestDB would have to be installed.
func TestValidateConfigReportsStorageBackend(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("PATH", t.TempDir())
	if bin, _ := storage.QdbInstalled(t.TempDir()); bin {
		t.Skip("a QuestDB is installed on this host")
	}
	cases := []struct {
		db, backend, source string
		warn                []string
	}{
		{"{url: 'postgresql://u:p@127.0.0.1:5432/d'}", "timescale", storage.BackendSourcePort, []string{storage.IssueDbTypeUnset}},
		{"{url: 'postgresql://u:p@127.0.0.1:5432/d', db_type: timescale}", "timescale", storage.BackendSourceExplicit, nil},
		{"{url: 'postgresql://u:p@db.example.com:8812/d'}", "questdb", storage.BackendSourcePort, []string{storage.IssueDbTypeUnset}},
	}
	for _, purpose := range []string{ValidateForLive, ValidateForBacktest} {
		for _, tc := range cases {
			yaml := "database: " + tc.db + "\n" + goodBody
			res := ValidateConfigFor(&config.LoadOptions{ConfigData: yaml, NoDefault: true, Env: config.EnvExpandAll(), TimeRangeOptional: purpose == ValidateForLive}, purpose, true)
			if res.Storage == nil || res.Storage.Backend != tc.backend || res.Storage.Source != tc.source {
				t.Fatalf("%s %s: storage = %+v", purpose, tc.db, res.Storage)
			}
			var warned []string
			for _, p := range res.Problems {
				if strings.HasPrefix(p.Code, "db_type") || p.Code == storage.IssueStorageBackendMissing {
					if p.Severity != config.SeverityWarning {
						t.Fatalf("%s is not a warning: %+v", p.Code, p)
					}
					warned = append(warned, p.Code)
				}
			}
			if strings.Join(warned, ",") != strings.Join(tc.warn, ",") {
				t.Fatalf("%s %s: warnings %v, want %v", purpose, tc.db, warned, tc.warn)
			}
		}
	}
	// an unset db_type on the QuestDB default port of this machine, with nothing installed or running, needs an install
	res := ValidateConfigFor(&config.LoadOptions{ConfigData: "database: {url: 'postgresql://u:p@127.0.0.1:8812/d'}\n" + goodBody, NoDefault: true, Env: config.EnvExpandAll(), TimeRangeOptional: true}, ValidateForLive, true)
	if res.Storage == nil || res.Storage.Backend != "questdb" || (!res.Storage.QuestDBListening && !res.Storage.NeedsInstall) {
		t.Fatalf("local questdb: %+v", res.Storage)
	}
	if res.Storage.NeedsInstall {
		found := false
		for _, p := range res.Problems {
			found = found || (p.Code == storage.IssueStorageBackendMissing && p.Severity == config.SeverityWarning && strings.Contains(p.Message, "install-questdb"))
		}
		if !found {
			t.Fatalf("no storage_backend_missing warning: %+v", res.Problems)
		}
	}
}
