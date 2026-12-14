package rule_test

import (
	"reflect"
	"testing"

	. "github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/market/rule/profile"
)

func TestProfileInfoEmbedded(t *testing.T) {
	r, err := profile.NewResolver()
	if err != nil {
		t.Fatal(err)
	}
	info, ok := r.Profile("cn_stock")
	if !ok {
		t.Fatal("cn_stock missing")
	}
	if info.Timezone != "Asia/Shanghai" || info.Desc == "" || info.Name != "cn_stock" {
		t.Errorf("info = %+v", info)
	}
	want := []SessionPolicy{{"default", "continuous"}, {"close_auc", "auction"}, {"open_auc", "auction"}}
	if !reflect.DeepEqual(info.Sessions, want) {
		t.Errorf("sessions = %+v, want %+v", info.Sessions, want)
	}
	// The view is a copy: changing it does not change the next read.
	info.Sessions[0].Mode = "closed"
	if again, _ := r.Profile("cn_stock"); again.Sessions[0].Mode != "continuous" {
		t.Errorf("view aliases the profile")
	}
	if _, ok := r.Profile("nope"); ok {
		t.Errorf("unknown profile found")
	}
}

func TestProfileInfoDescMerge(t *testing.T) {
	base := "name: t\ndesc: base text\ntimezone: Asia/Tokyo\ndefault: {tradability: {sessions: {default: continuous}}}"
	overlayNoDesc := "name: t\ndefault: {tradability: {sessions: {night: closed}}}"
	child := "name: t2\nextends: t\ndesc: child text"
	childNoDesc := "name: t3\nextends: t"
	overlayDesc := "name: t\ndesc: new text"
	r := loaded(t, base, overlayNoDesc, child, childNoDesc)
	get := func(n string) ProfileInfo {
		i, ok := r.Profile(n)
		if !ok {
			t.Fatalf("%s missing", n)
		}
		return i
	}
	if i := get("t"); i.Desc != "base text" || i.Timezone != "Asia/Tokyo" || len(i.Sessions) != 2 || i.Sessions[0].Kind != "default" {
		t.Errorf("overlay without desc: %+v", i)
	}
	if d := get("t2").Desc; d != "child text" {
		t.Errorf("extends with desc = %q", d)
	}
	if d := get("t3").Desc; d != "base text" {
		t.Errorf("extends without desc = %q", d)
	}
	r2 := loaded(t, base, overlayDesc)
	if i, _ := r2.Profile("t"); i.Desc != "new text" {
		t.Errorf("overlay desc = %q", i.Desc)
	}
}
