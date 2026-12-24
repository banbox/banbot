package kb

import (
	"reflect"
	"regexp"
	"strings"
	"testing"
)

func TestEmbeddedSkills(t *testing.T) {
	want := []string{
		"banbot-connect", "banbot-daily-check", "banbot-data-maintenance", "banbot-deploy-check", "banbot-factor-research",
		"banbot-live-ops", "banbot-migrate-strategy", "banbot-onboarding", "banbot-optimize", "banbot-research", "banbot-review",
		"banbot-risk-confirm", "banbot-router", "banbot-script-ops", "banbot-script-write", "banbot-troubleshoot",
	}
	if got := ListSkills(); !reflect.DeepEqual(got, want) {
		t.Fatalf("skills %v", got)
	}
	for _, name := range want {
		if md, err := GetSkill(name); err != nil || !strings.HasPrefix(md, "# Banbot") {
			t.Fatalf("skill %s: %v, %q", name, err, md)
		}
	}
	// Every cross reference between skills must point at an embedded skill.
	ref := regexp.MustCompile("`(banbot-[a-z-]+)`")
	for _, name := range want {
		md, _ := GetSkill(name)
		for _, m := range ref.FindAllStringSubmatch(md, -1) {
			if _, err := GetSkill(m[1]); err != nil && m[1] != "banbot-fleet" { // banbot-fleet is a server name, not a skill
				t.Errorf("skill %s references unknown skill %s", name, m[1])
			}
		}
	}
	// Live writes are approved in the dashboard only: no skill may tell an agent to replay with confirm set.
	for _, name := range want {
		if md, _ := GetSkill(name); strings.Contains(md, "with `confirm: true`") {
			t.Errorf("skill %s tells the agent to send confirm: true", name)
		}
	}
	if md, _ := GetSkill("banbot-live-ops"); !strings.Contains(md, "approval_url") || !strings.Contains(md, "get_operation") {
		t.Error("banbot-live-ops must describe the dashboard approval flow")
	}
	if _, err := GetSkill("../kb_ts_en"); err == nil {
		t.Fatal("expected an unknown skill error")
	}
}
