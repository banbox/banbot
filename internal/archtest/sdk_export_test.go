package archtest

import (
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/internal/sdkset"
)

// The machine-readable export (`banbot tool sdk-imports --json`) equals what the guard enforces: the same packages
// and modes, symbols equal to the live exported surface of each package (the snapshot test pins the snapshot to the
// source, this pins the export to the source), and every exported import path passes the guard's import check while
// banbot packages outside the set do not.
func TestSDKExportMatchesGuard(t *testing.T) {
	exp := sdkset.Build()
	if exp.SchemaVersion != sdkset.SchemaVersion || exp.Module != "github.com/banbox/banbot" {
		t.Fatalf("export header: %+v", exp)
	}
	want := map[string]bool{}
	for rel := range sdkPackages {
		want[modulePrefix+rel] = true
	}
	for _, p := range sdkExternalModules {
		want[p] = true
	}
	for p := range sdkExternalSymbols {
		want[p] = true
	}
	got := map[string]bool{}
	for _, p := range exp.Packages {
		if got[p.ImportPath] {
			t.Errorf("%s exported twice", p.ImportPath)
		}
		got[p.ImportPath] = true
		if !sdkImportAllowed(p.ImportPath) {
			t.Errorf("%s is exported but the guard rejects the import", p.ImportPath)
		}
		rel := strings.TrimPrefix(p.ImportPath, modulePrefix)
		names, isSDK := sdkPackages[rel]
		if ext, ok := sdkExternalSymbols[p.ImportPath]; ok {
			rel, names, isSDK = p.ImportPath, ext, true
		}
		switch p.Mode {
		case sdkset.ModePackage, sdkset.ModeSymbols:
			wantNames := slices.Sorted(slices.Values(names))
			if len(names) == 0 && len(sdkset.EngineOnly()[rel]) > 0 {
				wantNames = sdkset.SurfaceNames(rel) // a whole package minus its engine-only names is exported by names
			}
			if !isSDK || (p.Mode == sdkset.ModePackage) != (len(wantNames) == 0) || !slices.Equal(p.Names, wantNames) {
				t.Errorf("%s: mode %s / names %v do not match the guard %v", p.ImportPath, p.Mode, p.Names, names)
				continue
			}
			live, err := exportedSurface(sdkSurfaceDir(t, rel), names, sdkset.EngineOnly()[rel]...)
			if err != nil {
				t.Errorf("%s: %v", p.ImportPath, err)
				continue
			}
			var have []string
			for _, s := range p.Symbols {
				have = append(have, s.Kind+" "+s.Name)
			}
			slices.Sort(have)
			if p.ImportPath == "github.com/banbox/banexg" {
				have, live = slices.DeleteFunc(have, isPendingSDKName), slices.DeleteFunc(live, isPendingSDKName)
			}
			if !slices.Equal(have, live) {
				t.Errorf("%s: exported symbols differ from the live surface (export %d, source %d)", p.ImportPath, len(have), len(live))
			}
		case sdkset.ModeModule:
			if !slices.Contains(sdkExternalModules, p.ImportPath) || len(p.Symbols) > 0 {
				t.Errorf("%s: bad module entry", p.ImportPath)
			}
		default:
			t.Errorf("%s: unknown mode %q", p.ImportPath, p.Mode)
		}
	}
	for path := range want {
		if !got[path] {
			t.Errorf("%s is enforced by the guard but missing from the export", path)
		}
	}
	for _, bad := range []string{"biz", "biz/orders", "execution", "strat/engine", "orm/ormo/extra", "factor/research/internal", "utils", "exg"} {
		if sdkImportAllowed(modulePrefix+bad) && !got[modulePrefix+bad] {
			t.Errorf("the guard allows %s but the export does not list it", bad)
		}
	}
	// a narrowed package exports nothing but its listed names (and their methods)
	for _, p := range exp.Packages {
		if p.Mode != sdkset.ModeSymbols {
			continue
		}
		for _, s := range p.Symbols {
			top, _, _ := strings.Cut(s.Name, ".")
			if !slices.Contains(p.Names, top) {
				t.Errorf("%s exports %s %s outside its narrowing list", p.ImportPath, s.Kind, s.Name)
			}
		}
	}
}
