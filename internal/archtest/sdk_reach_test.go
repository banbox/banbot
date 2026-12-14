package archtest

import (
	"bufio"
	"go/ast"
	"go/types"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/banbox/banbot/internal/sdkset"
	"golang.org/x/tools/go/packages"
)

// The strategy SDK is a trust boundary: strategy code is compiled into the engine process and may use exactly the
// stable import set. What matters is therefore not which names it can write but which VALUES it can come to hold.
// This guard type-checks the stable set with go/types and follows every value strategy code can obtain to a fixed
// point:
//
//   - roots are the results of the exported functions, the exported variables and the exported methods of the
//     exported types (a type literal holds only what the author put in, so its fields are not followed from the
//     root, only from a value that was obtained);
//   - from a value of a named type the walk follows exported fields (including embedded ones), exported methods
//     (the method set of the pointer type), the elements of containers, the results of function values and the
//     parameters of callbacks (the engine hands those to author code);
//   - types of this module, banexg and banta are entered; other modules and the standard library are only checked
//     against the deny list.
//
// Reaching a denied type is a finding. A finding is either fixed (the handle is replaced by a narrow facet or the
// symbol leaves the stable set) or listed in sdk_reach_allowlist.txt with the reason it is a deliberate author
// capability. Entries that no longer match fail the test, so the file only shrinks.

// reachDeny is the deny list, by type identity: "pkgpath" denies every type of a package, "pkgpath.Type" one
// type. Module paths are relative to github.com/banbox/banbot. A package rule lists its permitted types after the
// reason as "except" names.
type reachRule struct {
	pkg    string
	typ    string   // "" = the whole package
	except []string // types of a whole-package rule that stay allowed
	why    string
}

var reachDeny = []reachRule{
	// exchange handles and credentials
	{pkg: "github.com/banbox/banexg", typ: "Venue", why: "exchange handle: Call and GetAccount give raw signed requests and account credentials"},
	{pkg: "github.com/banbox/banexg", typ: "Exchange", why: "exchange handle"},
	{pkg: "github.com/banbox/banexg", typ: "Account", why: "exchange account state with credentials"},
	{pkg: "github.com/banbox/banexg", typ: "Credential", why: "API credentials"},
	{pkg: "github.com/banbox/banexg", typ: "Token", why: "venue access token"},
	// exchange constructors and adapters, and the network clients a strategy could use to reach one
	{pkg: "github.com/banbox/banexg/bex", why: "exchange constructors (bex.New builds a client with credentials)"},
	{pkg: "github.com/banbox/banexg/exchanges/...", why: "exchange adapters"},
	{pkg: "github.com/banbox/banexg/onchain/...", why: "on-chain venue adapters"},
	{pkg: "github.com/banbox/banexg/utils", typ: "HttpClient", why: "HTTP client"},
	{pkg: "net/http", why: "HTTP clients, transports and servers", except: []string{"Header", "Cookie"}},
	{pkg: "net", why: "network connections and listeners", except: []string{"IP", "IPNet", "HardwareAddr"}},
	{pkg: "github.com/gorilla/websocket", why: "websocket connections"},
	{pkg: "os/exec", why: "process execution"},
	{pkg: "plugin", why: "dynamic code loading"},
	{pkg: "syscall", why: "raw system calls"},
	// configuration with secrets: only the policy types a strategy reads stay allowed
	{pkg: "config", except: []string{"RunPolicyConfig", "UniverseConfig", "FutureUniverseConfig", "CommonPairFilter", "StratPerfConfig", "TimeTuple", "BadParamError", "ParamRange"},
		why: "the full config carries database URLs, API keys and secrets"},
	// storage and database handles
	{pkg: "orm/storage", why: "storage backend, queries and database pools"},
	{pkg: "orm/qdbx", why: "QuestDB handles"},
	{pkg: "orm/sqlitex", why: "SQLite handles"},
	{pkg: "exg/calendarsync", why: "calendar storage"},
	{pkg: "exg/market", why: "market context holding exchange handles"},
	{pkg: "github.com/jackc/pgx/v5", why: "database connection"},
	{pkg: "github.com/jackc/pgx/v5/pgxpool", why: "database pool"},
	{pkg: "github.com/jackc/pgx/v5/pgconn", why: "database connection"},
	{pkg: "github.com/questdb/go-questdb-client/v3", why: "QuestDB ingestion client"},
	{pkg: "database/sql", typ: "DB", why: "database handle"},
	{pkg: "database/sql", typ: "Tx", why: "database transaction"},
	{pkg: "database/sql", typ: "Conn", why: "database connection"},
	{pkg: "os", typ: "File", why: "raw file handle"},
	{pkg: "os", typ: "Root", why: "raw filesystem root"},
	// execution hub, store and ledger writers, process root
	{pkg: "execution/store", why: "execution store"},
	// the ledger package is mostly value types (snapshots, specs, enums) that results may carry; its writers are denied
	{pkg: "execution/ledger", typ: "Ledger", why: "ledger writer"},
	{pkg: "execution/ledger", typ: "Book", why: "ledger book"},
	{pkg: "execution/ledger", typ: "BookLedger", why: "ledger writer"},
	{pkg: "execution/ledger", typ: "LedgerEnv", why: "ledger environment"},
	{pkg: "execution/ledger", typ: "Sleeve", why: "strategy sleeve of the shared account"},
	{pkg: "execution/ledger", typ: "SleeveObserver", why: "sleeve writer"},
	{pkg: "execution/ledger", typ: "SettleEmitter", why: "settlement writer"},
	{pkg: "execution/ledger", typ: "ExecutionAdapter", why: "venue execution adapter"},
	{pkg: "execution/ledger", typ: "NativeConditionalAdapter", why: "venue execution adapter"},
	{pkg: "execution/account", why: "account executor and shared account", except: []string{"PaperFillModel"}},
	{pkg: "execution/venue", why: "venue adapters that send orders"},
	{pkg: "execution/hub", why: "execution hub"},
	{pkg: "rtenv", why: "runtime environment: config, accounts, symbols, process state"},
	{pkg: "internal/shutdown", why: "process kill switch"},
	{pkg: "internal/lifecycle", why: "process lifecycle"},
	// stream handles: a value that writes to (or reads from) a file, the process's standard streams or a socket,
	// whatever sits behind the interface. Taking one as a parameter is fine (the author supplies it), obtaining one is not.
	{pkg: "io", typ: "Writer", why: "write handle (file, standard stream or socket behind the interface)"},
	{pkg: "io", typ: "WriteCloser", why: "write handle"},
	{pkg: "io", typ: "WriteSeeker", why: "write handle"},
	{pkg: "io", typ: "WriterAt", why: "write handle"},
	{pkg: "io", typ: "StringWriter", why: "write handle"},
	{pkg: "io", typ: "ReadWriter", why: "read/write handle"},
	{pkg: "io", typ: "ReadWriteCloser", why: "read/write handle"},
	{pkg: "io", typ: "ReadWriteSeeker", why: "read/write handle"},
	{pkg: "io", typ: "Reader", why: "read handle (file, standard stream or socket behind the interface)"},
	{pkg: "io", typ: "ReadCloser", why: "read handle"},
	{pkg: "io", typ: "ReadSeeker", why: "read handle"},
	{pkg: "io", typ: "ReadSeekCloser", why: "read handle"},
	{pkg: "io", typ: "ReaderAt", why: "read handle"},
	{pkg: "io/fs", typ: "FS", why: "filesystem handle"},
	{pkg: "io/fs", typ: "File", why: "file handle"},
	{pkg: "bufio", why: "buffered stream over a read/write handle"},
	{pkg: "log", typ: "Logger", why: "standard logger: writes to a stream of the process"},
	{pkg: "os", typ: "Process", why: "process handle"},
	{pkg: "os", typ: "Signal", why: "process signal"},
	// engine-side capabilities
	{pkg: "internal/strathooks", why: "engine-only capability token"},
}

// reachGated are exported types whose values only the engine can produce: every function that returns them takes
// the engine capability token, and the type's zero value is inert. They are not walked.
var reachGated = map[string]string{
	"strat.JobEngine": "returned only by strat.Kernel, which requires the unforgeable strathooks.Token; the zero value holds no job",
}

// Besides the deny list of types, a value strategy code obtains must not CARRY a credential: an exported field,
// or a method result, that is named like one (token, secret, password, API key ...) and holds text or bytes, or
// whose type is named like one. The engine holds such values (the caller's API token, venue keys, channel
// secrets); author code gets the facts it needs without them. A finding reads "<member> -> credential".
const (
	credentialFinding = "credential"
	credentialWhy     = "named or typed like a credential (token, secret, password, API key): strategy code must not obtain it"
)

// credentialWords are the lower-case words that name a credential; credentialPairs are two-word names.
var (
	credentialWords = []string{"token", "tokens", "secret", "secrets", "password", "passwd", "pwd", "passphrase", "credential", "credentials", "apikey", "privkey",
		"dsn", "jwt", "bearer", "cookie", "cookies", "authorization"}
	credentialPairs = [][2]string{{"api", "key"}, {"private", "key"}, {"access", "key"}, {"auth", "key"}, {"signing", "key"}}
)

// nameWords splits an identifier into lower-case words: APIKey -> api key, accessToken -> access token,
// api_secret -> api secret.
func nameWords(name string) []string {
	var words []string
	runes := []rune(name)
	start := 0
	flush := func(end int) {
		if end > start {
			words = append(words, strings.ToLower(string(runes[start:end])))
		}
		start = end
	}
	upper := func(r rune) bool { return r >= 'A' && r <= 'Z' }
	lower := func(r rune) bool { return r >= 'a' && r <= 'z' }
	for i, r := range runes {
		switch {
		case r == '_':
			flush(i)
			start = i + 1
		case i > 0 && upper(r) && lower(runes[i-1]):
			flush(i)
		case i > 0 && i+1 < len(runes) && upper(r) && upper(runes[i-1]) && lower(runes[i+1]):
			flush(i)
		}
	}
	flush(len(runes))
	return words
}

// credentialName reports whether an identifier names a credential.
func credentialName(name string) bool {
	words := nameWords(name)
	for i, word := range words {
		if slices.Contains(credentialWords, word) {
			return true
		}
		for _, pair := range credentialPairs {
			if word == pair[0] && i+1 < len(words) && (words[i+1] == pair[1] || words[i+1] == pair[1]+"s") {
				return true
			}
		}
	}
	return false
}

// carriesText reports whether a value of type t can hold a credential by itself: text or bytes, directly or in a
// container. Counters, flags and durations named after a token are not credentials.
func carriesText(t types.Type) bool {
	switch u := types.Unalias(t).Underlying().(type) {
	case *types.Basic:
		return u.Info()&types.IsString != 0
	case *types.Pointer:
		return carriesText(u.Elem())
	case *types.Slice:
		if b, ok := u.Elem().Underlying().(*types.Basic); ok && b.Kind() == types.Byte {
			return true
		}
		return carriesText(u.Elem())
	case *types.Array:
		return carriesText(u.Elem())
	case *types.Map:
		return carriesText(u.Elem())
	case *types.Interface:
		return true
	}
	return false
}

// credentialType reports whether t is (a pointer to or a container of) a named type that is named like a credential.
func credentialType(t types.Type) bool {
	switch u := types.Unalias(t).(type) {
	case *types.Named:
		return u.Obj().Pkg() != nil && credentialName(u.Obj().Name())
	case *types.Pointer:
		return credentialType(u.Elem())
	case *types.Slice:
		return credentialType(u.Elem())
	case *types.Map:
		return credentialType(u.Elem())
	}
	return false
}

// credentialMember reports whether a field of the given name and type carries a credential.
func credentialMember(name string, t types.Type) bool {
	return credentialType(t) || credentialName(name) && carriesText(t)
}

// credentialResult reports whether a method of the given name yields a credential.
func credentialResult(name string, s *types.Signature) bool {
	for v := range s.Results().Variables() {
		if credentialMember(name, v.Type()) {
			return true
		}
	}
	return false
}

func (r reachRule) matches(module string, obj *types.TypeName) bool {
	if obj.Pkg() == nil {
		return false
	}
	path := strings.TrimPrefix(obj.Pkg().Path(), module+"/")
	if prefix, ok := strings.CutSuffix(r.pkg, "/..."); ok {
		if path != prefix && !strings.HasPrefix(path, prefix+"/") {
			return false
		}
	} else if path != r.pkg {
		return false
	}
	if r.typ != "" {
		return obj.Name() == r.typ
	}
	for _, e := range r.except {
		if e == obj.Name() {
			return false
		}
	}
	return true
}

func relPath(p string) string { return strings.TrimPrefix(p, sdkset.Module+"/") }

func (w *reachWalker) key(obj *types.TypeName) string {
	if obj.Pkg() == nil {
		return obj.Name()
	}
	return strings.TrimPrefix(obj.Pkg().Path(), w.module+"/") + "." + obj.Name()
}

type reachWalker struct {
	tokenPkg string // package below the module whose Token parameter gates a function
	module   string // import path prefix of the module under test; its packages are named relative to it
	rules    []reachRule
	gated    map[string]string
	follow   func(pkgPath string) bool
	findings map[string]string // "from -> denied" => reason
	seen     map[*types.TypeName]bool
	methSeen map[*types.TypeName]bool
	reached  map[string]bool // every named type reached, "pkg.Name"
}

func newReachWalker(module string, rules []reachRule, gated map[string]string, follow func(string) bool) *reachWalker {
	return &reachWalker{module: module, rules: rules, gated: gated, follow: follow, findings: map[string]string{}, seen: map[*types.TypeName]bool{},
		methSeen: map[*types.TypeName]bool{}, reached: map[string]bool{}}
}

func (w *reachWalker) denied(obj *types.TypeName) string {
	for _, r := range w.rules {
		if r.matches(w.module, obj) {
			return r.why
		}
	}
	return ""
}

// value walks a value of type t that strategy code holds; label names how it was reached.
func (w *reachWalker) value(t types.Type, label string) {
	switch t := t.(type) {
	case *types.Named:
		obj := t.Obj()
		if obj.Pkg() == nil {
			return
		}
		if why := w.denied(obj); why != "" {
			w.findings[label+" -> "+w.key(obj)] = why
			return
		}
		if _, gated := w.gated[w.key(obj)]; gated {
			w.findings[label+" -> "+w.key(obj)] = "gated engine type reached without the capability token"
			return
		}
		if !w.follow(obj.Pkg().Path()) {
			return
		}
		w.reached[w.key(obj)] = true
		for i := 0; i < t.TypeArgs().Len(); i++ {
			w.value(t.TypeArgs().At(i), label)
		}
		if w.seen[obj] {
			return
		}
		w.seen[obj] = true
		w.fieldsOf(t.Origin().Underlying(), w.key(obj), t)
		w.methods(t.Origin(), w.key(obj))
	case *types.Alias:
		w.value(types.Unalias(t), label)
	case *types.Pointer:
		w.value(t.Elem(), label)
	case *types.Slice:
		w.value(t.Elem(), label)
	case *types.Array:
		w.value(t.Elem(), label)
	case *types.Chan:
		w.value(t.Elem(), label)
	case *types.Map:
		w.value(t.Key(), label)
		w.value(t.Elem(), label)
	case *types.Signature:
		w.callable(t, label, true)
	case *types.Struct:
		w.fieldsOf(t, label, nil)
	case *types.Interface:
		w.ifaceMethods(t, label)
	}
}

// callable follows what a function value yields: its results, and the parameters of callbacks it takes (and, for a
// function VALUE that strategy code assigned or the engine calls, its own parameters when received is true).
func (w *reachWalker) callable(s *types.Signature, label string, received bool) {
	for v := range s.Results().Variables() {
		w.value(v.Type(), label)
	}
	for v := range s.Params().Variables() {
		if fn, ok := types.Unalias(v.Type()).Underlying().(*types.Signature); ok {
			for p := range fn.Params().Variables() {
				w.value(p.Type(), label)
			}
		} else if received {
			w.value(v.Type(), label)
		}
	}
}

func (w *reachWalker) fieldsOf(u types.Type, label string, _ types.Type) {
	switch u := u.(type) {
	case *types.Struct:
		for f := range u.Fields() {
			if f.Exported() && credentialMember(f.Name(), f.Type()) {
				w.findings[label+"."+f.Name()+" -> "+credentialFinding] = credentialWhy
				continue
			}
			if f.Exported() || f.Embedded() && exportedEmbedded(f) {
				w.value(f.Type(), label+"."+f.Name())
			}
		}
	case *types.Interface:
		w.ifaceMethods(u, label)
	case *types.Signature:
		w.callable(u, label, true)
	default:
		w.value(u, label)
	}
}

func exportedEmbedded(f *types.Var) bool {
	// the promoted exported fields and methods of an embedded unexported type are reachable; walk it
	return true
}

func (w *reachWalker) ifaceMethods(it *types.Interface, label string) {
	for m := range it.Methods() {
		if m.Exported() {
			if credentialResult(m.Name(), m.Type().(*types.Signature)) {
				w.findings[label+"."+m.Name()+" -> "+credentialFinding] = credentialWhy
				continue
			}
			w.callable(m.Type().(*types.Signature), label+"."+m.Name(), true)
		}
	}
}

// methods follows the exported methods of the pointer method set of a named type.
func (w *reachWalker) methods(n *types.Named, label string) {
	if _, ok := n.Underlying().(*types.Interface); ok {
		return
	}
	for sel := range types.NewMethodSet(types.NewPointer(n)).Methods() {
		m := sel.Obj().(*types.Func)
		if !m.Exported() {
			continue
		}
		if w.seen[n.Obj()] && credentialResult(m.Name(), m.Type().(*types.Signature)) {
			// only on a value strategy code obtained: the methods of a root type run on what the author put in
			w.findings[label+"."+m.Name()+" -> "+credentialFinding] = credentialWhy
			continue
		}
		w.callable(m.Type().(*types.Signature), label+"."+m.Name(), false)
	}
}

// tokenGated reports whether a function takes the engine capability token.
func (w *reachWalker) tokenGated(s *types.Signature) bool {
	for v := range s.Params().Variables() {
		if n, ok := types.Unalias(v.Type()).(*types.Named); ok && n.Obj().Pkg() != nil &&
			strings.TrimPrefix(n.Obj().Pkg().Path(), w.module+"/") == w.tokenPkg {
			return true
		}
	}
	return false
}

// roots walks the stable set from its roots: sdk maps a package path below the module to the names it is narrowed
// to (nil = every exported name).
func (w *reachWalker) roots(pkgs []*packages.Package, sdk map[string][]string) {
	for _, p := range pkgs {
		rel := strings.TrimPrefix(p.PkgPath, w.module+"/")
		names, isSDK := sdk[rel]
		only := map[string]bool{}
		for _, n := range names {
			only[n] = true
		}
		scope := p.Types.Scope()
		for _, n := range scope.Names() {
			obj := scope.Lookup(n)
			if !obj.Exported() || isSDK && len(names) > 0 && !only[n] {
				continue
			}
			label := rel + "." + n
			switch o := obj.(type) {
			case *types.Func:
				if isSDK && !w.tokenGated(o.Type().(*types.Signature)) {
					w.callable(o.Type().(*types.Signature), label, false)
				}
			case *types.Var:
				if isSDK {
					w.value(o.Type(), label)
				}
			case *types.TypeName:
				named, ok := types.Unalias(o.Type()).(*types.Named)
				if !ok {
					continue
				}
				if _, gated := w.gated[w.key(named.Obj())]; gated {
					continue
				}
				if why := w.denied(named.Obj()); why != "" {
					w.findings[label+" -> "+w.key(named.Obj())] = why
					continue
				}
				w.methods(named, label)
				if rel == p.PkgPath {
					// a narrowed type of another module: its values come from the engine, so what its fields hold counts
					w.value(named, label)
				}
			}
		}
	}
}

func reachRoots(t *testing.T) *reachWalker { return reachRootsWith(t, nil) }

// reachRootsWith adds names to the external packages of the stable set (to prove the guard rejects them).
func reachRootsWith(t *testing.T, extra map[string][]string) *reachWalker {
	t.Helper()
	sdk := sdkset.Packages()
	var patterns []string
	for rel := range sdk {
		patterns = append(patterns, sdkset.Module+"/"+rel)
	}
	for rel := range sdkset.EngineOnly() {
		sdk[rel] = sdkset.SurfaceNames(rel) // the stable names of a package minus its engine-only symbols
	}
	for path, names := range sdkset.ExternalSymbols() {
		sdk[path] = append(slices.Clone(names), extra[path]...)
		patterns = append(patterns, path)
	}
	for _, path := range sdkset.ExternalModules() {
		sdk[path] = nil // the whole package
		patterns = append(patterns, path)
	}
	pkgs, err := packages.Load(&packages.Config{Mode: packages.NeedName | packages.NeedTypes | packages.NeedImports | packages.NeedDeps,
		Dir: filepath.Join("..", "..")}, patterns...)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range pkgs {
		if len(p.Errors) > 0 {
			t.Fatalf("%s: %v", p.PkgPath, p.Errors[0])
		}
	}
	w := newReachWalker(sdkset.Module, reachDeny, reachGated, func(path string) bool {
		return strings.HasPrefix(path, sdkset.Module+"/") || strings.HasPrefix(path, "github.com/banbox/banexg") ||
			strings.HasPrefix(path, "github.com/banbox/banta") || strings.HasPrefix(path, "gonum.org/v1/gonum/")
	})
	w.tokenPkg = "internal/strathooks"
	w.roots(pkgs, sdk)
	return w
}

func loadReachAllowlist(t *testing.T) map[string]string {
	t.Helper()
	f, err := os.Open("sdk_reach_allowlist.txt")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	out := map[string]string{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, why, ok := strings.Cut(line, " # ")
		if !ok || strings.TrimSpace(why) == "" {
			t.Fatalf("allowlist line needs a reason after ' # ': %q", line)
		}
		out[strings.TrimSpace(key)] = strings.TrimSpace(why)
	}
	return out
}

func TestSDKReachabilityDenyList(t *testing.T) {
	w := reachRoots(t)
	if os.Getenv("SDK_REACH_PRINT") != "" {
		var r []string
		for k := range w.reached {
			r = append(r, k)
		}
		sort.Strings(r)
		t.Log("REACHED\n" + strings.Join(r, "\n"))
	}
	allow := loadReachAllowlist(t)
	var fresh, stale []string
	for k, why := range w.findings {
		if _, ok := allow[k]; !ok {
			fresh = append(fresh, k+"  # "+why)
		}
	}
	for k := range allow {
		if _, ok := w.findings[k]; !ok && !strings.HasPrefix(k, "ambient ") {
			stale = append(stale, k)
		}
	}
	sort.Strings(fresh)
	sort.Strings(stale)
	if len(fresh) > 0 {
		t.Errorf("strategy code reaches %d denied capabilities through the stable import set:\n  %s\n"+
			"fix them (narrow facet, or leave the stable set) or list a deliberate capability with its reason in sdk_reach_allowlist.txt",
			len(fresh), strings.Join(fresh, "\n  "))
	}
	if len(stale) > 0 {
		t.Errorf("sdk_reach_allowlist.txt entries no longer match any finding, delete them:\n  %s", strings.Join(stale, "\n  "))
	}
}

// strat.Host and strat.Runtime are exported (and so in the stable surface) because the engine and its test doubles
// name them, but their methods and fields hand out the full config, the account book and the catalog. That is safe
// only while no value of either type can reach strategy code: they appear solely behind the token-gated
// strat.JobEngine (Host/Runtime/SetRuntime) and in engine-only parameters. A new function, field or method that
// returns or exposes one of them to a strategy must fail here before the deny rules even apply.
func TestSDKHostAndRuntimeAreNotAuthorReachable(t *testing.T) {
	w := reachRoots(t)
	for _, name := range []string{"strat.Host", "strat.Runtime", "strat.JobEngine", "rtenv.AccountBook", "orm/catalog.Catalog", "config.Config"} {
		if w.reached[name] {
			t.Errorf("%s is reachable from strategy code through the stable import set", name)
		}
	}
}

// TestSDKStableSurfaceDoesNotTouchDeniedPackages is the second half of the guard: the first follows the VALUES a
// strategy can obtain, this one looks at what the exported functions and methods of the stable set DO. An exported
// body that calls into a denied package (opens a database, writes the execution ledger, reads a file by a caller
// supplied path) acts with the process's authority even though no handle is returned. Such uses are findings the
// same way; a deliberate one is listed in sdk_reach_allowlist.txt as "ambient pkg.Func -> deniedpackage".
func TestSDKStableSurfaceDoesNotTouchDeniedPackages(t *testing.T) {
	sdk := sdkset.Packages()
	var patterns []string
	for rel := range sdk {
		patterns = append(patterns, sdkset.Module+"/"+rel)
	}
	for rel := range sdkset.EngineOnly() {
		sdk[rel] = sdkset.SurfaceNames(rel)
	}
	for path, names := range sdkset.ExternalSymbols() {
		sdk[path] = names
		patterns = append(patterns, path)
	}
	for _, path := range sdkset.ExternalModules() {
		sdk[path] = nil
		patterns = append(patterns, path)
	}
	pkgs, err := packages.Load(&packages.Config{Mode: packages.NeedName | packages.NeedTypes | packages.NeedSyntax |
		packages.NeedTypesInfo | packages.NeedImports, Dir: filepath.Join("..", "..")}, patterns...)
	if err != nil {
		t.Fatal(err)
	}
	found := map[string]string{}
	for _, p := range pkgs {
		if len(p.Errors) > 0 {
			t.Fatalf("%s: %v", p.PkgPath, p.Errors[0])
		}
		rel := relPath(p.PkgPath)
		names := sdk[rel]
		only := map[string]bool{}
		for _, n := range names {
			only[n] = true
		}
		for _, file := range p.Syntax {
			for _, decl := range file.Decls {
				fn, ok := decl.(*ast.FuncDecl)
				if !ok || fn.Body == nil || !fn.Name.IsExported() {
					continue
				}
				top := fn.Name.Name
				label := rel + "." + fn.Name.Name
				if fn.Recv != nil {
					top = recvName(fn.Recv.List[0].Type)
					if !ast.IsExported(top) {
						continue
					}
					label = rel + "." + top + "." + fn.Name.Name
				}
				if len(names) > 0 && !only[top] {
					continue
				}
				ast.Inspect(fn.Body, func(n ast.Node) bool {
					sel, ok := n.(*ast.SelectorExpr)
					if !ok {
						return true
					}
					use := p.TypesInfo.Uses[sel.Sel]
					if use == nil || use.Pkg() == nil || use.Pkg() == p.Types {
						return true
					}
					if why := deniedPackage(use); why != "" {
						found["ambient "+label+" -> "+relPath(use.Pkg().Path())] = why
					}
					return true
				})
			}
		}
	}
	allow := loadReachAllowlist(t)
	var fresh, stale []string
	for k, why := range found {
		if _, ok := allow[k]; !ok {
			fresh = append(fresh, k+"  # "+why)
		}
	}
	for k := range allow {
		if strings.HasPrefix(k, "ambient ") {
			if _, ok := found[k]; !ok {
				stale = append(stale, k)
			}
		}
	}
	sort.Strings(fresh)
	sort.Strings(stale)
	if len(fresh) > 0 {
		t.Errorf("exported functions of the stable import set act through denied packages:\n  %s", strings.Join(fresh, "\n  "))
	}
	if len(stale) > 0 {
		t.Errorf("sdk_reach_allowlist.txt entries no longer match, delete them:\n  %s", strings.Join(stale, "\n  "))
	}
}

// deniedPackage reports why the object's package is on the deny list as a whole (an object whose package has only
// type-level rules is not an ambient use).
func deniedPackage(obj types.Object) string {
	path := relPath(obj.Pkg().Path())
	for _, r := range reachDeny {
		if r.pkg == path && r.typ == "" && len(r.except) == 0 && path != "internal/strathooks" {
			return r.why
		}
	}
	return ""
}

// The walker itself is tested on a fixture module: each denied shape must be found (result fields, methods of a
// root type, callback parameters, embedded promotion, gated types without the token) and the clean shapes must not.
func TestReachWalkerFindsEveryShape(t *testing.T) {
	dir, err := filepath.Abs(filepath.Join("testdata", "reachfix"))
	if err != nil {
		t.Fatal(err)
	}
	pkgs, err := packages.Load(&packages.Config{Mode: packages.NeedName | packages.NeedTypes | packages.NeedImports | packages.NeedDeps,
		Dir: dir, Env: append(os.Environ(), "GOWORK=off", "GOFLAGS=-mod=mod")}, "./sdk")
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range pkgs {
		if len(p.Errors) > 0 {
			t.Fatal(p.Errors[0])
		}
	}
	w := newReachWalker("fixture.test/reach",
		[]reachRule{{pkg: "db", why: "database"}, {pkg: "internal/hooks", why: "token"}},
		map[string]string{"sdk.Kernel": "gated"},
		func(path string) bool { return strings.HasPrefix(path, "fixture.test/reach/") })
	w.tokenPkg = "internal/hooks"
	w.roots(pkgs, map[string][]string{"sdk": nil})
	want := []string{
		"sdk.Session.Conn -> db.Conn",
		"sdk.Facet.Raw -> db.Conn",
		"sdk.WithCallback -> db.Pool",
		"sdk.Inner.Pool -> db.Pool",
		"sdk.Leaked -> sdk.Kernel",
		"sdk.Caller.Token -> " + credentialFinding,
		"sdk.Caller.Session -> " + credentialFinding,
		"sdk.Caller.Password -> " + credentialFinding,
	}
	var got []string
	for k := range w.findings {
		got = append(got, k)
	}
	sort.Strings(got)
	for _, k := range want {
		if _, ok := w.findings[k]; !ok {
			t.Errorf("the walker missed %q; found %v", k, got)
		}
	}
	for _, k := range got {
		if strings.Contains(k, "Hidden") || strings.Contains(k, "NewKernel") || strings.Contains(k, "Kernel.Conn") || strings.Contains(k, "Safe") ||
			strings.Contains(k, "Caller.User") || strings.Contains(k, "TokenNum") || strings.Contains(k, "APIKey.ID") {
			t.Errorf("the walker reported a clean shape: %q", k)
		}
	}
}

// The external modules of the stable set (banta, the numeric gonum packages) are listed as a whole, so the guard
// must really have loaded and walked them: both halves of the guard cover them (reachRootsWith, the ambient scan),
// and the walk enters their types. A module that stopped being pure (a value reaching a denied type, an exported
// body calling a denied package) fails TestSDKReachabilityDenyList / TestSDKStableSurfaceDoesNotTouchDeniedPackages.
func TestSDKExternalModulesAreClean(t *testing.T) {
	w := reachRoots(t)
	for _, path := range sdkset.ExternalModules() {
		found := false
		for k := range w.reached {
			if strings.HasPrefix(k, path+".") {
				found = true
				break
			}
		}
		// packages of plain functions (floats, mathext) define no named types for the walk to enter
		typed := strings.HasSuffix(path, "/mat") || strings.HasSuffix(path, "/optimize") || strings.HasSuffix(path, "/distuv")
		if !found && typed {
			t.Errorf("the reachability walk never entered %s", path)
		}
	}
	for k, why := range w.findings {
		for _, path := range sdkset.ExternalModules() {
			if strings.HasPrefix(k, path+".") {
				t.Errorf("external module %s reaches a denied capability: %s  # %s", path, k, why)
			}
		}
	}
}

// Names that would hand strategy code an exchange client or a network client are findings: the guard really
// reaches through the narrowed banexg list.
func TestReachGuardRejectsExchangeSymbolsOfBanexg(t *testing.T) {
	w := reachRootsWith(t, map[string][]string{"github.com/banbox/banexg": {"Venue", "Exchange", "NewHttpClient", "Account"}})
	var got []string
	for k := range w.findings {
		got = append(got, k)
	}
	joined := strings.Join(got, "\n")
	for _, want := range []string{"banexg.Venue", "banexg.Exchange", "net/http.Client"} {
		if !strings.Contains(joined, want) {
			t.Errorf("no finding mentions %s; findings:\n%s", want, joined)
		}
	}
}

// A value that holds a stream handle is a finding whatever the interface hides: gonum's optimize.Printer carries
// the process's standard output in its Writer field, which is why the stable set narrows that package by name.
func TestReachGuardRejectsStreamHandles(t *testing.T) {
	const pkg = "gonum.org/v1/gonum/optimize"
	for _, name := range []string{"NewPrinter", "Printer"} {
		if slices.Contains(sdkset.ExternalSymbols()[pkg], name) {
			t.Errorf("%s.%s is in the stable set", pkg, name)
		}
	}
	if slices.Contains(sdkset.ExternalModules(), pkg) {
		t.Errorf("%s is listed as a whole package: Printer would be part of the stable set", pkg)
	}
	w := reachRootsWith(t, map[string][]string{pkg: {"NewPrinter"}})
	found := false
	for k := range w.findings {
		if strings.Contains(k, "optimize.Printer.Writer -> io.Writer") {
			found = true
		}
	}
	if !found {
		t.Errorf("the walker did not report the write handle of optimize.Printer; findings: %v", w.findings)
	}
}

// The credential rule goes by words, so a name that only contains the letters is not one.
func TestCredentialNames(t *testing.T) {
	for _, name := range []string{"Token", "AccessToken", "APIKey", "ApiKey", "api_secret", "APISecret", "Password", "Pwd", "PrivateKey",
		"Credentials", "BotToken", "SecretValues", "DSN", "Authorization"} {
		if !credentialName(name) {
			t.Errorf("%s is a credential name", name)
		}
	}
	for _, name := range []string{"User", "Key", "Tokenizer", "Secretary", "Keys", "JobKey", "StreamKey", "Roles", "Passed", "APIVersion"} {
		if credentialName(name) {
			t.Errorf("%s is not a credential name", name)
		}
	}
}
