package research

import (
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/config"
)

func TestRemapSourcesRestoresClientNames(t *testing.T) {
	dir := t.TempDir()
	local := filepath.Join(dir, "a.yml")
	in := &Inspection{
		Origins:    map[string]config.FieldOrigin{"x": {Source: local}, "y": {Source: "other"}},
		Strategies: []StrategyInspection{{Resolved: map[string]ResolvedValue{"p": {Origin: config.FieldOrigin{Source: local}}}}},
	}
	in.RemapSources([]string{local}, []string{"@config.yml"})
	if in.Origins["x"].Source != "@config.yml" || in.Origins["y"].Source != "other" ||
		in.Strategies[0].Resolved["p"].Origin.Source != "@config.yml" {
		t.Fatalf("origins not remapped: %+v", in)
	}
}

func TestCatalogListsEngines(t *testing.T) {
	c := Catalog()
	if c.Version != 1 || len(c.Engines) != 2 || !c.LiveBindingRequired {
		t.Fatalf("catalog = %+v", c)
	}
}
