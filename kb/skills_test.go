package kb

import (
	"reflect"
	"regexp"
	"strings"
	"testing"
)

func TestEmbeddedSkills(t *testing.T) {
	want := []string{
		"banbot-challenge", "banbot-connect", "banbot-daily-check", "banbot-data-maintenance", "banbot-deploy-check", "banbot-factor-research",
		"banbot-live-ops", "banbot-migrate-strategy", "banbot-onboarding", "banbot-optimize", "banbot-paper-graduation",
		"banbot-research", "banbot-review",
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
	// The server rejects a client-supplied confirm on every live write and destructive research tool, so a
	// skill may only mention it to forbid it.
	forbids := regexp.MustCompile("never|rejected|不接受|不要|禁止|不传")
	for _, name := range want {
		md, _ := GetSkill(name)
		for _, line := range strings.Split(md, "\n") {
			for _, sentence := range regexp.MustCompile("[。.;；] ?").Split(line, -1) {
				if regexp.MustCompile(`confirm(=|: )true`).MatchString(sentence) && !forbids.MatchString(sentence) {
					t.Errorf("skill %s tells the agent to send confirm: true: %q", name, sentence)
				}
			}
		}
	}
	// A skill that names a tool needing Web UI approval must say how the approval works.
	approved := regexp.MustCompile("`(delete_bt_reports|run_data_maintenance|start_deploy|stop_deploy)`")
	for _, name := range want {
		if md, _ := GetSkill(name); approved.MatchString(md) && (!strings.Contains(md, "confirm_id") || !strings.Contains(md, "confirm_url")) {
			t.Errorf("skill %s names a tool that needs approval without confirm_id and confirm_url", name)
		}
	}
	if md, _ := GetSkill("banbot-live-ops"); !strings.Contains(md, "approval_url") || !strings.Contains(md, "get_operation") {
		t.Error("banbot-live-ops must describe the dashboard approval flow")
	}
	if _, err := GetSkill("../kb_ts_en"); err == nil {
		t.Fatal("expected an unknown skill error")
	}
}
