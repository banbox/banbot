package testguard_test

import (
	"context"
	"net"
	"net/http"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/testguard"
)

func TestProviderEnvNames(t *testing.T) {
	for _, name := range []string{"PERPLEXITY_API_KEY", "BBX_LLM_URL", "BBX_CLAUDE_KEY", "ALI_AYJ_ID", "BNB_AYJ_SECRET",
		"EXA_API_KEY", "X_KEY", "OPENAI_API_KEY", "SMTP_HOST", "GH_TOKEN", "SSH_AUTH_SOCK", "https_proxy",
		"BANSITE_PAYMENT_API_KEY", "BANBOT_PLAIN_TOKEN"} {
		if !testguard.IsProviderEnv(name) {
			t.Errorf("%s is kept", name)
		}
	}
	for _, name := range []string{"PATH", "HOME", "GOCACHE", "PGPASSWORD", "BANSITE_TEST_DATABASE_URL",
		"BANBOT_TEST_PG_URL", "BB_E2E_PG", "MONKEY"} {
		if testguard.IsProviderEnv(name) {
			t.Errorf("%s is removed", name)
		}
	}
}

func TestEnvironmentIsScrubbed(t *testing.T) {
	if os.Getenv(testguard.LiveEnv) == "1" {
		t.Skip("live run")
	}
	cmd := exec.Command(os.Args[0], "-test.run=TestHelperPrintEnv", "-test.v")
	cmd.Env = []string{"PERPLEXITY_API_KEY=fake", "https_proxy=http://127.0.0.1:1", "TESTGUARD_HELPER=1", "HOME=" + t.TempDir()}
	out, err := cmd.CombinedOutput()
	if err != nil || !strings.Contains(string(out), "kept=[]") {
		t.Fatalf("err=%v out=%s", err, out)
	}
}

func TestHelperPrintEnv(t *testing.T) {
	if os.Getenv("TESTGUARD_HELPER") != "1" {
		t.Skip("helper")
	}
	var kept []string
	for _, n := range []string{"PERPLEXITY_API_KEY", "https_proxy"} {
		if os.Getenv(n) != "" {
			kept = append(kept, n)
		}
	}
	t.Logf("kept=%v", kept)
}

func TestLoopbackAndReservedNames(t *testing.T) {
	if _, err := net.DefaultResolver.LookupHost(context.Background(), "nothing.invalid"); err == nil {
		t.Fatal("a reserved name resolved")
	}
	for _, url := range []string{"http://10.255.255.1/", "http://203.0.113.5/", "http://nohost/"} {
		if _, err := http.Get(url); err == nil {
			t.Fatalf("%s was reachable", url)
		}
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	go http.Serve(l, http.NotFoundHandler())
	resp, err := http.Get("http://" + l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
}

func TestDataDirIsFreshAndRemoved(t *testing.T) {
	if os.Getenv(testguard.LiveEnv) == "1" {
		t.Skip("live run")
	}
	for _, inherited := range []string{"/nonsense/ban-data", ""} {
		cmd := exec.Command(os.Args[0], "-test.run=TestHelperDataDir$", "-test.v")
		cmd.Env = []string{"TESTGUARD_HELPER=1", "BanDataDir=" + inherited, "BanStratDir=/nonsense/strats",
			"TMPDIR=" + t.TempDir()}
		out, err := cmd.CombinedOutput()
		_, rest, ok := strings.Cut(string(out), "datadir=")
		if err != nil || !ok {
			t.Fatalf("err=%v out=%s", err, out)
		}
		dir, _, _ := strings.Cut(rest, ";")
		if !strings.HasPrefix(dir, strings.TrimPrefix(cmd.Env[3], "TMPDIR=")) || !strings.Contains(rest, "strat=;") {
			t.Fatalf("inherited %q: %s", inherited, out)
		}
		if runtime.GOOS == "windows" {
			continue
		}
		for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(100 * time.Millisecond) {
			if _, err := os.Stat(dir); os.IsNotExist(err) {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s was not removed", dir)
			}
		}
	}
}

func TestHelperDataDir(t *testing.T) {
	if os.Getenv("TESTGUARD_HELPER") != "1" {
		t.Skip("helper")
	}
	dir := os.Getenv("BanDataDir")
	if st, err := os.Stat(dir); err != nil || !st.IsDir() {
		t.Fatalf("data dir %q: %v", dir, err)
	}
	t.Logf("datadir=%s;strat=%s;", dir, os.Getenv("BanStratDir"))
}

// The crash cannot be recovered from, so it is observed from a child process.
func TestLeavingLoopbackCrashes(t *testing.T) {
	if os.Getenv(testguard.LiveEnv) == "1" {
		t.Skip("live run")
	}
	if url := os.Getenv("TESTGUARD_DIAL"); url != "" {
		_, _ = http.Get(url)
		return
	}
	for _, url := range []string{"https://api.perplexity.ai/v1/decisions", "https://1.1.1.1/"} {
		cmd := exec.Command(os.Args[0], "-test.run=TestLeavingLoopbackCrashes$")
		cmd.Env = append(os.Environ(), "TESTGUARD_DIAL="+url, testguard.AllowEnv+"=")
		out, err := cmd.CombinedOutput()
		if err == nil || !strings.Contains(string(out), "offline test tried to leave loopback") {
			t.Fatalf("%s: err=%v out=%.400s", url, err, out)
		}
	}
}

func TestLiveAllowed(t *testing.T) {
	for _, c := range []struct {
		live, allow string
		hosts       []string
		want        bool
	}{
		{"", "", []string{"binance.com"}, false},
		{"1", "", nil, true},
		{"", "binance.com", nil, false},
		{"", "binance.com", []string{"binance.com"}, true},
		{"", "binance.com", []string{"binance.com", "binance.vision"}, false},
		{"", " Binance.com , binance.vision", []string{"binance.com", "binance.vision"}, true},
	} {
		t.Setenv(testguard.LiveEnv, c.live)
		t.Setenv(testguard.AllowEnv, c.allow)
		if got := testguard.LiveAllowed(c.hosts...); got != c.want {
			t.Errorf("LiveAllowed(%v) with live=%q allow=%q = %v", c.hosts, c.live, c.allow, got)
		}
	}
}
