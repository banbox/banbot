// Package testguard keeps test binaries away from external providers. Test files import it for its side effect:
//
//	import _ "github.com/banbox/banbot/testguard"
//
// At process start of a test binary it
//   - removes provider credentials and proxies from the environment, and replaces BanDataDir with a fresh empty
//     directory (removed when the binary ends) and drops BanStratDir, so neither the tests nor the processes they
//     start can use the operator's;
//   - ends the binary on a name lookup of, or an HTTP dial to, anything but loopback, so the test that tried
//     fails even when it ignores the error. Names that cannot exist (.invalid, .test, .example, single labels) and
//     private or documentation addresses only get an error.
//
// Opting out, only for tests that need the real thing (they keep their own switches too and skip unless LiveAllowed):
//   - BAN_TEST_LIVE=1 turns the guard off.
//   - BAN_TEST_ALLOW_HOSTS=binance.com,binance.vision keeps credentials removed but lets these domains (and their
//     subdomains) be reached, for tests that read public market data.
//
// A dial to a public IP literal by a client with its own transport is not seen from inside the process; run the
// tests under a loopback-only sandbox to cover that.
//
// TestEveryTestDirIsHermetic enforces the import.
package testguard

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	LiveEnv  = "BAN_TEST_LIVE"
	AllowEnv = "BAN_TEST_ALLOW_HOSTS"
	// DoneEnv marks the environment as already cleaned, so that a test which re-executes its own binary keeps the
	// fake values it passes to the child. A test whose child gets an allow-listed environment has to set it there
	// itself, or the child drops BanStratDir and BanDataDir again.
	DoneEnv = "BAN_TEST_GUARDED"
)

var (
	// providerName matches variables that hold, or point to, a provider credential.
	providerName = regexp.MustCompile(`(?i)(^(BBX|PERPLEXITY|OPENAI|ANTHROPIC|ZAI|GLM|DEEPSEEK|GEMINI|NUVA|EXA|CLOUDFLARE|OSS|ALI|ALIBABA|AWS|SMTP|TELEGRAM|TG|BNB|VIDU|XMAX|ZZY|ORCA|CLAUDE)_)|((_|^)(KEY|SECRET|TOKEN|PASSWORD|PASSWD|CREDENTIALS)$)`)
	// testOwned are variables of the test setup itself, never provider credentials.
	testOwned = regexp.MustCompile(`^(BANBOT_TEST_|BANSITE_TEST_|BB_E2E_|PG)`)
	proxyName = regexp.MustCompile(`(?i)^(https?|all|ftp|ws|wss|socks)_proxy$`)
)

func init() {
	if !testing.Testing() || os.Getenv(LiveEnv) == "1" {
		return
	}
	if os.Getenv(DoneEnv) == "" {
		scrubEnv()
		_ = os.Setenv(DoneEnv, "1")
	}
	guardNetwork(parseAllow(os.Getenv(AllowEnv)))
}

// LiveAllowed reports whether tests may use the real network: BAN_TEST_LIVE=1, or BAN_TEST_ALLOW_HOSTS covers every
// one of hosts. Without hosts only BAN_TEST_LIVE=1 does.
func LiveAllowed(hosts ...string) bool {
	if os.Getenv(LiveEnv) == "1" {
		return true
	}
	allow := parseAllow(os.Getenv(AllowEnv))
	for _, h := range hosts {
		if judge(h, allow) != pass {
			return false
		}
	}
	return len(hosts) > 0
}

// IsProviderEnv reports whether the guard removes the variable of this name.
func IsProviderEnv(name string) bool {
	if testOwned.MatchString(name) {
		return false
	}
	return name == "SSH_AUTH_SOCK" || proxyName.MatchString(name) || providerName.MatchString(name)
}

func scrubEnv() {
	for _, kv := range os.Environ() {
		if name, _, ok := strings.Cut(kv, "="); ok && IsProviderEnv(name) {
			_ = os.Unsetenv(name)
		}
	}
	// The operator's directories hold real exchange and database credentials in their config files. Neither value is
	// read: whatever the shell has, every test binary gets an empty data directory of its own and no strategy one.
	_ = os.Unsetenv("BanStratDir")
	_ = os.Unsetenv("BanDataDir")
	if dir, err := os.MkdirTemp("", "ban-test-datadir-"); err == nil {
		_ = os.Setenv("BanDataDir", dir)
		removeAtExit(dir)
	}
}

// removeAtExit deletes dir once this process is gone. Go has no exit hook and a test binary may end through os.Exit
// or a crash, so a small detached shell watches for that. Where there is no shell the directory stays in the
// temporary directory.
func removeAtExit(dir string) {
	cmd := exec.Command("/bin/sh", "-c", `while kill -0 "$1" 2>/dev/null; do sleep 1; done; exec rm -rf -- "$2"`,
		"testguard-cleanup", strconv.Itoa(os.Getpid()), dir)
	cmd.Env = []string{"PATH=/usr/bin:/bin"}
	cmd.Dir = os.TempDir() // it must not keep a test's directory busy
	if cmd.Start() == nil {
		_ = cmd.Process.Release()
	}
}

func parseAllow(raw string) []string {
	var res []string
	for _, h := range strings.Split(raw, ",") {
		if h = strings.ToLower(strings.Trim(strings.TrimSpace(h), ".")); h != "" {
			res = append(res, h)
		}
	}
	return res
}

type verdict int

const (
	pass    verdict = iota // loopback or allow-listed
	nowhere                // cannot leave this machine or cannot exist: an ordinary error
	outward                // a real remote: end the binary
)

func blocked() error { return errors.New("testguard: offline test may not leave loopback") }

func judge(host string, allow []string) verdict {
	host = strings.ToLower(strings.TrimSuffix(host, "."))
	if i := strings.IndexByte(host, '%'); i >= 0 {
		host = host[:i]
	}
	if ip := net.ParseIP(host); ip != nil {
		switch {
		case ip.IsLoopback() || ip.IsUnspecified():
			return pass
		case ip.IsPrivate() || ip.IsLinkLocalUnicast() || isDocumentation(ip):
			return nowhere
		}
		return outward
	}
	if host == "" || host == "localhost" || strings.HasSuffix(host, ".localhost") {
		return pass
	}
	for _, a := range allow {
		if host == a || strings.HasSuffix(host, "."+a) {
			return pass
		}
	}
	if !strings.Contains(host, ".") {
		return nowhere
	}
	switch tld := host[strings.LastIndexByte(host, '.')+1:]; tld {
	case "invalid", "test", "example", "local", "internal", "arpa":
		return nowhere
	}
	for _, d := range []string{"example.com", "example.net", "example.org"} {
		if host == d || strings.HasSuffix(host, "."+d) {
			return nowhere
		}
	}
	return outward
}

func isDocumentation(ip net.IP) bool {
	v4 := ip.To4()
	if v4 == nil {
		return len(ip) == net.IPv6len && ip[0] == 0x20 && ip[1] == 0x01 && ip[2] == 0x0d && ip[3] == 0xb8
	}
	return (v4[0] == 192 && v4[1] == 0 && v4[2] == 2) || (v4[0] == 198 && v4[1] == 51 && v4[2] == 100) ||
		(v4[0] == 203 && v4[1] == 0 && v4[2] == 113)
}

func guardNetwork(allow []string) {
	// every lookup of the Go resolver, whatever client makes it
	net.DefaultResolver = &net.Resolver{PreferGo: true, Dial: func(ctx context.Context, _, addr string) (net.Conn, error) {
		return &dnsConn{ctx: ctx, server: addr, allow: allow}, nil
	}}
	// clients of the default transport (and clones of it): no proxy, and IP literals are judged too
	if t, ok := http.DefaultTransport.(*http.Transport); ok {
		dialer := &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}
		t.Proxy = nil
		t.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			if host, _, err := net.SplitHostPort(addr); err == nil && net.ParseIP(host) != nil {
				switch judge(host, allow) {
				case outward:
					refuse("dial " + addr)
				case nowhere:
					return nil, blocked()
				}
			}
			return dialer.DialContext(ctx, network, addr)
		}
	}
}

// refuse ends the test binary. It exits instead of panicking so that no recover can swallow it.
func refuse(what string) {
	stacks := make([]byte, 1<<20)
	stacks = stacks[:runtime.Stack(stacks, true)]
	fmt.Fprintf(os.Stderr, "testguard: offline test tried to leave loopback: %s\n%s\n", what, stacks)
	os.Exit(2)
}

// dnsConn stands in for the connection to the DNS server. It is not a PacketConn, so the resolver writes one
// length-prefixed query to it; only a query for an allow-listed name is forwarded, over TCP.
type dnsConn struct {
	ctx    context.Context
	server string
	allow  []string
	up     net.Conn
}

func (c *dnsConn) Write(b []byte) (int, error) {
	if c.up == nil {
		switch name := trimSearch(queryName(b), searchDomains); judge(name, c.allow) {
		case outward:
			refuse("DNS lookup of " + name)
		case nowhere:
			return 0, blocked()
		}
		up, err := (&net.Dialer{}).DialContext(c.ctx, "tcp", c.server)
		if err != nil {
			return 0, err
		}
		if deadline, ok := c.ctx.Deadline(); ok {
			_ = up.SetDeadline(deadline)
		}
		c.up = up
	}
	return c.up.Write(b)
}

// searchDomains are the suffixes the resolver appends to a name before or after trying it as written.
var searchDomains = readSearchDomains("/etc/resolv.conf")

func readSearchDomains(path string) []string {
	data, _ := os.ReadFile(path)
	var res []string
	for _, line := range strings.Split(string(data), "\n") {
		if f := strings.Fields(line); len(f) > 1 && (f[0] == "search" || f[0] == "domain") {
			res = append(res, parseAllow(strings.Join(f[1:], ","))...)
		}
	}
	return res
}

func trimSearch(name string, search []string) string {
	for _, s := range search {
		if base, ok := strings.CutSuffix(strings.ToLower(name), "."+s); ok {
			return base
		}
	}
	return name
}

// queryName reads the name of a DNS query framed for a stream: 2 bytes of length, a 12 byte header, then the name
// as length-prefixed labels.
func queryName(b []byte) string {
	var labels []string
	for i := 2 + 12; i < len(b) && b[i] != 0 && i+1+int(b[i]) <= len(b); i += 1 + int(b[i]) {
		labels = append(labels, string(b[i+1:i+1+int(b[i])]))
	}
	return strings.Join(labels, ".")
}

func (c *dnsConn) Read(b []byte) (int, error) {
	if c.up == nil {
		return 0, blocked()
	}
	return c.up.Read(b)
}

func (c *dnsConn) Close() error {
	if c.up == nil {
		return nil
	}
	return c.up.Close()
}

func (c *dnsConn) LocalAddr() net.Addr              { return &net.TCPAddr{} }
func (c *dnsConn) RemoteAddr() net.Addr             { return &net.TCPAddr{} }
func (c *dnsConn) SetDeadline(time.Time) error      { return nil }
func (c *dnsConn) SetReadDeadline(time.Time) error  { return nil }
func (c *dnsConn) SetWriteDeadline(time.Time) error { return nil }
