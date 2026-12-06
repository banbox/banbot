package kb

import (
	"reflect"
	"strings"
	"testing"
)

func TestEmbeddedSkills(t *testing.T) {
	want := []string{"banbot-live-ops", "banbot-optimize", "banbot-research", "banbot-script-ops", "banbot-script-write"}
	if got := ListSkills(); !reflect.DeepEqual(got, want) {
		t.Fatalf("skills %v", got)
	}
	for _, name := range want {
		if md, err := GetSkill(name); err != nil || !strings.HasPrefix(md, "# Banbot") {
			t.Fatalf("skill %s: %v, %q", name, err, md)
		}
	}
	if _, err := GetSkill("../kb_ts_en"); err == nil {
		t.Fatal("expected an unknown skill error")
	}
}
