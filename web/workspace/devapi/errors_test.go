package devapi

import (
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/workspace/fail"
	"github.com/banbox/banexg/errs"
)

func TestResearchTaskErrorPassesTheCallersMistake(t *testing.T) {
	temp := filepath.Join(os.TempDir(), "banbot-web-config-123", "c.yml")
	home, _ := os.UserHomeDir()
	for name, tc := range map[string]struct {
		err  error
		code string
		want string
	}{
		"required":  {errs.NewMsg(errs.CodeParamRequired, "run_policy is required"), mcp.CodeInvalidArgument, "run_policy is required"},
		"invalid":   {errs.NewMsg(errs.CodeParamInvalid, "parse %s: bad value", temp), mcp.CodeInvalidArgument, "c.yml: bad value"},
		"not found": {errs.NewMsg(errs.CodeDataNotFound, "no file %s", filepath.Join(home, "My Data", "x", "a.yml")), mcp.CodeNotFound, "a.yml"},
		"yaml":      {errors.New("yaml: line 2: did not find expected node content"), mcp.CodeInvalidArgument, "line 2"},
		"workspace": {fail.Invalid("configs", "configuration path is empty"), mcp.CodeInvalidArgument, "path is empty"},
		"windows":   {errs.NewMsg(errs.CodeParamInvalid, `open C:\Users\me\data\a.yml`), mcp.CodeInvalidArgument, "a.yml"},
		"url":       {errs.NewMsg(errs.CodeParamInvalid, "bad url postgres://u:topsecret@db/x"), mcp.CodeInvalidArgument, "bad url"},
	} {
		got := mcp.Classify(McpResearchTaskError(tc.err, "submission", "configs"))
		if got.Code != tc.code || !strings.Contains(got.Reason, tc.want) || got.Next == "" {
			t.Errorf("%s: %+v", name, got)
		}
		for _, secret := range []string{os.TempDir(), home, `C:\Users`, "topsecret", "  at "} {
			if secret != "" && strings.Contains(got.Reason, secret) {
				t.Errorf("%s: leaks %q: %s", name, secret, got.Reason)
			}
		}
	}
}

func TestResearchTaskErrorHidesInternalFailures(t *testing.T) {
	for name, err := range map[string]error{
		"plain":   errors.New("open /srv/private/db: disk I/O error"),
		"runtime": errs.NewMsg(errs.CodeRunTime, "select from /srv/private/db failed"),
		"failed":  fail.Failed("execution", "", "store at /srv/private broke"),
	} {
		got := mcp.Classify(McpResearchTaskError(err, "submission", "configs"))
		if got.Code != mcp.CodeInternal || strings.Contains(got.Reason, "private") ||
			!regexp.MustCompile(`^research task operation failed \(error id [A-Z0-9]{8}\)$`).MatchString(got.Reason) {
			t.Errorf("%s: %+v", name, got)
		}
	}
}
