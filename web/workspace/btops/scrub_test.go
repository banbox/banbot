package btops

import (
	"strings"
	"testing"
)

func TestLogPagesMaskConfiguredCredentials(t *testing.T) {
	h := Host{Secrets: func() []string { return []string{"venue-api-key-1"} }}
	got := h.scrubLog("request with venue-api-key-1 to postgresql://u:db-pass@h/db failed")
	if strings.Contains(got, "venue-api-key-1") || strings.Contains(got, "db-pass") {
		t.Fatalf("log page = %q", got)
	}
	if got := (Host{}).scrubLog("plain line"); got != "plain line" {
		t.Fatalf("log page = %q", got)
	}
}
