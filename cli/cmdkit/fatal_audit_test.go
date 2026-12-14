package cmdkit

import (
	"fmt"
	"go/constant"
	"go/types"
	"os"
	"sort"
	"strings"
	"testing"

	"github.com/banbox/banbot/orm"
	"golang.org/x/tools/go/packages"
)

const (
	modulePath       = "github.com/banbox/banbot"
	exgErrsPath      = "github.com/banbox/banexg/errs"
	errorClassesFile = "testdata/error_classes.txt"
	unclassified     = "UNCLASSIFIED"
)

// Classes of error_classes.txt besides a FatalCodes code. A line is "<kind> <qualified name> <class>".
var specialClasses = map[string]string{
	"internal":     "classified as internal_error (exit 1) unless a wrapping errs.Error gives it a code",
	"=error_code":  "an errs.Error: classified by its banexg / core code (TestEveryErrorCodeConstantHasAFatalCode)",
	"=db_kind":     "an orm.DBError: classified by its kind",
	"=query_code":  "a QueryError: carries its own stable code",
	"=exit_status": "ends the process with its own exit status, without a fatal line of its own",
	"=config_rule": "a typed config.Issue: bad_config with the rule code in detail",
}

type auditPkgs struct {
	pkgs []*packages.Package
	errT *types.Interface
}

var auditLoaded *auditPkgs

// loadAudit type-checks the module and banexg's errs package once for the audit tests.
func loadAudit(t *testing.T) *auditPkgs {
	t.Helper()
	if testing.Short() {
		t.Skip("the error audit type-checks the whole module")
	}
	if auditLoaded != nil {
		return auditLoaded
	}
	pkgs, err := packages.Load(&packages.Config{Mode: packages.NeedName | packages.NeedTypes | packages.NeedImports | packages.NeedDeps,
		Dir: "../.."}, modulePath+"/...", exgErrsPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, pkg := range pkgs {
		for _, e := range pkg.Errors {
			t.Fatalf("load %s: %v", pkg.PkgPath, e)
		}
	}
	auditLoaded = &auditPkgs{pkgs: pkgs, errT: types.Universe.Lookup("error").Type().Underlying().(*types.Interface)}
	return auditLoaded
}

func (a *auditPkgs) pkg(path string) *packages.Package {
	for _, pkg := range a.pkgs {
		if pkg.PkgPath == path {
			return pkg
		}
	}
	return nil
}

// intConsts are the integer constants of a package whose name starts with prefix and whose type is the named type
// typeName ("" = an untyped or plain int constant).
func intConsts(pkg *packages.Package, prefix string, typeName string) map[string]int64 {
	out := map[string]int64{}
	scope := pkg.Types.Scope()
	for _, name := range scope.Names() {
		c, ok := scope.Lookup(name).(*types.Const)
		if !ok || !strings.HasPrefix(name, prefix) || c.Val().Kind() != constant.Int {
			continue
		}
		named, isNamed := c.Type().(*types.Named)
		if typeName == "" && isNamed || typeName != "" && (!isNamed || named.Obj().Name() != typeName) {
			continue
		}
		v, _ := constant.Int64Val(c.Val())
		out[name] = v
	}
	return out
}

// TestEveryErrorCodeConstantHasAFatalCode enumerates every error code constant an errs.Error can carry (core.Err*
// of banbot, errs.Code* of banexg) and every orm.ErrKind: each must map to a stable fatal code of FatalCodes. A
// new code constant fails here until it is given a code (internal_error is an explicit choice, not a default).
func TestEveryErrorCodeConstantHasAFatalCode(t *testing.T) {
	audit := loadAudit(t)
	seen := 0
	for _, src := range []struct{ path, prefix string }{{modulePath + "/core", "Err"}, {exgErrsPath, "Code"}} {
		pkg := audit.pkg(src.path)
		if pkg == nil {
			t.Fatalf("package %s not loaded", src.path)
		}
		for name, value := range intConsts(pkg, src.prefix, "") {
			seen++
			code := CodeOf(int(value))
			if code == "" {
				t.Errorf("%s.%s (%d) has no fatal code: add it to coreCodes / exgCodes", pkg.Name, name, value)
			} else if _, ok := FatalCodes[code]; !ok {
				t.Errorf("%s.%s maps to %q, which is not in FatalCodes", pkg.Name, name, code)
			}
		}
	}
	if seen < 80 {
		t.Fatalf("only %d error code constants found: the enumeration is broken", seen)
	}
	kinds := intConsts(audit.pkg(modulePath+"/orm"), "Err", "ErrKind")
	if len(kinds) < 8 {
		t.Fatalf("only %d orm.ErrKind constants found", len(kinds))
	}
	for name, value := range kinds {
		if _, ok := dbKindCodes[orm.ErrKind(value)]; !ok {
			t.Errorf("orm.%s has no fatal code in dbKindCodes", name)
		}
	}
}

// errorInventory lists every error type ("type") and every package-level error value ("var") of the module's
// non-test code, by qualified name.
func errorInventory(audit *auditPkgs) map[string]string {
	out := map[string]string{}
	for _, pkg := range audit.pkgs {
		if pkg.PkgPath != exgErrsPath && pkg.PkgPath != modulePath && !strings.HasPrefix(pkg.PkgPath, modulePath+"/") {
			continue
		}
		rel := strings.TrimPrefix(strings.TrimPrefix(pkg.PkgPath, modulePath), "/")
		if pkg.PkgPath == exgErrsPath {
			rel = "banexg/errs"
		}
		scope := pkg.Types.Scope()
		for _, name := range scope.Names() {
			switch obj := scope.Lookup(name).(type) {
			case *types.TypeName:
				if obj.IsAlias() || types.IsInterface(obj.Type()) {
					continue
				}
				if types.Implements(obj.Type(), audit.errT) || types.Implements(types.NewPointer(obj.Type()), audit.errT) {
					out[rel+"."+name] = "type"
				}
			case *types.Var:
				if types.Implements(obj.Type(), audit.errT) {
					out[rel+"."+name] = "var"
				}
			}
		}
	}
	return out
}

// TestEveryErrorTypeIsClassified compares the error types and package-level error values of the module with
// testdata/error_classes.txt: each has a class there, a fatal code that ClassifyError gives it or an explicit
// special class (internal, ...). A new error type or sentinel fails until it is classified; UPDATE_GOLDEN=1
// rewrites the file, adding new entries as UNCLASSIFIED and dropping the ones that are gone.
func TestEveryErrorTypeIsClassified(t *testing.T) {
	inventory := errorInventory(loadAudit(t))
	if len(inventory) < 40 {
		t.Fatalf("only %d error types and values found: the enumeration is broken", len(inventory))
	}
	classes := map[string]string{}
	raw, _ := os.ReadFile(errorClassesFile)
	for _, line := range strings.Split(string(raw), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 3 && !strings.HasPrefix(line, "#") {
			classes[fields[0]+" "+fields[1]] = fields[2]
		}
	}
	if os.Getenv("UPDATE_GOLDEN") == "1" {
		var b strings.Builder
		b.WriteString("# Every error type and package-level error value of the module with its class at the CLI boundary\n")
		b.WriteString("# (--error-format json): a code of cmdkit.FatalCodes that ClassifyError gives it, or one of\n")
		special := make([]string, 0, len(specialClasses))
		for name := range specialClasses {
			special = append(special, name)
		}
		sort.Strings(special)
		for _, name := range special {
			fmt.Fprintf(&b, "#   %-13s %s\n", name, specialClasses[name])
		}
		b.WriteString("# Guard: TestEveryErrorTypeIsClassified (UPDATE_GOLDEN=1 adds new entries as UNCLASSIFIED).\n")
		keys := make([]string, 0, len(inventory))
		for name, kind := range inventory {
			keys = append(keys, kind+" "+name)
		}
		sort.Strings(keys)
		for _, key := range keys {
			class := classes[key]
			if class == "" {
				class = unclassified
			}
			fmt.Fprintf(&b, "%s %s\n", key, class)
		}
		if err := os.WriteFile(errorClassesFile, []byte(b.String()), 0o644); err != nil {
			t.Fatal(err)
		}
		t.Logf("rewrote %s", errorClassesFile)
		return
	}
	for name, kind := range inventory {
		key := kind + " " + name
		class, ok := classes[key]
		switch {
		case !ok:
			t.Errorf("%s is not in %s: classify it (a FatalCodes code or a special class)", key, errorClassesFile)
		case class == unclassified:
			t.Errorf("%s is UNCLASSIFIED in %s", key, errorClassesFile)
		default:
			_, isCode := FatalCodes[class]
			if _, isSpecial := specialClasses[class]; !isCode && !isSpecial {
				t.Errorf("%s: class %q is neither a FatalCodes code nor a special class", key, class)
			}
		}
		delete(classes, key)
	}
	for key := range classes {
		t.Errorf("%s lists %s, which no longer exists (UPDATE_GOLDEN=1 drops it)", errorClassesFile, key)
	}
}
