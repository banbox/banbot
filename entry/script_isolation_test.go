package entry

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/web/scriptmcp"
)

// Bots of one host share the data dir (klines, market info). A bot that is given its own script directory
// (BanScriptDir) must not see, read, activate or disable the scripts of another bot.
func TestScriptDirIsolatesBotsSharingADataDir(t *testing.T) {
	dataDir, botA, botB := t.TempDir(), t.TempDir(), t.TempDir()
	host := func(botDir string) *scriptShared {
		t.Setenv("BanScriptDir", filepath.Join(botDir, "scripts"))
		sh, err := NewRoot().installScriptHost(dataDir)
		if err != nil || sh == nil {
			t.Fatalf("installScriptHost: %v %v", sh, err)
		}
		return sh
	}
	ctx := context.Background()
	b := host(botB)
	src := `const meta={name:'secret',slot:'signal',capabilities:['notify']};
function onBar(ctx){ ctx.notify('info','bot B secret level'); }`
	if _, _, err := b.backend.Put(ctx, scriptmcp.PutRequest{Name: "secret", Source: src}); err != nil {
		t.Fatal(err)
	}
	if err := b.backend.Activate(ctx, scriptmcp.Version{Name: "secret", Version: 1}, scriptmcp.Activation{}); err != nil {
		t.Fatal(err)
	}

	a := host(botA)
	if list, err := a.backend.List(ctx); err != nil || len(list) != 0 {
		t.Fatalf("bot A lists bot B's scripts: %+v %v", list, err)
	}
	if v, err := a.backend.Get(ctx, "secret", 0); err == nil {
		t.Fatalf("bot A reads bot B's source: %q", v.Source)
	}
	if err := a.backend.Activate(ctx, scriptmcp.Version{Name: "secret", Version: 1}, scriptmcp.Activation{}); err == nil {
		t.Fatal("bot A activates bot B's script")
	}
	if act := a.backend.ActiveAll(); len(act) != 0 {
		t.Fatalf("bot A sees active scripts of bot B: %+v", act)
	}
	if err := a.backend.Disable(ctx, "secret"); err == nil {
		if _, ok := b.backend.Active("secret"); !ok {
			t.Fatal("bot A disabled bot B's script")
		}
	}
	if list, _ := b.backend.List(ctx); len(list) != 1 {
		t.Fatalf("bot B lost its own script: %+v", list)
	}
}
