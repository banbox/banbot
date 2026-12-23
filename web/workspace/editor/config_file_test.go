package editor

import (
	"strings"
	"testing"
)

// The legacy upgrade keeps originals as *.bak beside the config; they hold the same credentials.
func TestConfigBackupsAreMasked(t *testing.T) {
	for path, want := range map[string]bool{
		"config.yml": true, "a/B.YAML": true, "config.local.yml.bak": true,
		"config.local.yml.pre-upgrade-20260101-000000.bak": true, "main.go": false, "data.bak": false, "yml": false,
	} {
		if IsConfigFile(path) != want {
			t.Errorf("IsConfigFile(%q) = %v", path, !want)
		}
	}
	if got := view("config.yml.bak", "api_key: ZzSecretKey123\n"); strings.Contains(got, "ZzSecret") {
		t.Errorf("backup shown with its credential: %s", got)
	}
}
