package tool

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/entry/preflight"
)

const checkAccountConfig = `base_currency: USDT
database: {url: 'postgresql://admin:` + secretSentinel + `@127.0.0.1:1/test', db_type: postgres}
markets:
  crypto: {venue: binance, type: linear}
accounts:
  paper: {venue: binance}
`

func runCheckAccount(t *testing.T, args ...string) (stdout string, err error) {
	t.Helper()
	cmd := NewCheckAccount()
	cmd.SilenceUsage, cmd.SilenceErrors = true, true
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&bytes.Buffer{})
	cmd.SetArgs(append([]string{"--json", "--no-default", "--config-data", checkAccountConfig}, args...))
	err = cmd.Execute()
	return out.String(), err
}

// A paper account holds no credentials: it is skipped without a venue call, and a run with nothing failed exits 0.
func TestCheckAccountSkipsAccountsWithoutCredentials(t *testing.T) {
	out, err := runCheckAccount(t, "--env", "prod")
	var envelope struct {
		Version int
		Data    preflight.AccountsReport
	}
	if err != nil || json.Unmarshal([]byte(out), &envelope) != nil || envelope.Version != cmdkit.SchemaVersion ||
		envelope.Data.SchemaVersion != CheckAccountSchemaVersion || !envelope.Data.OK || envelope.Data.Skipped != 1 ||
		envelope.Data.Results[0].Reason != preflight.SkipNoCredentials {
		t.Fatalf("err=%v out=%s", err, out)
	}
	if strings.Contains(out, secretSentinel) || strings.Contains(out, "postgresql://") {
		t.Fatalf("leaked a secret: %s", out)
	}
}

func TestCheckAccountUnknownAccountIsAUsageError(t *testing.T) {
	out, err := runCheckAccount(t, "--account", "nope")
	if err == nil || !strings.Contains(out, `"invalid_arguments"`) || strings.Contains(out, `"data"`) {
		t.Fatalf("err=%v out=%s", err, out)
	}
}

// Untyped failures (venue or parser text can quote credentials) are reduced to a fixed message.
func TestCheckAccountFailureNeverEchoesText(t *testing.T) {
	got := checkAccountFailure(errors.New("dial postgresql://u:" + secretSentinel + "@h/db"))
	if strings.Contains(got.Error(), secretSentinel) {
		t.Fatalf("%v", got)
	}
}

// Without --env the configuration's env decides: dry_run holds no credentials, so the account is skipped with that reason.
func TestCheckAccountDryRunEnvIsSkippedWithAReason(t *testing.T) {
	out, err := runCheckAccount(t)
	if err != nil || !strings.Contains(out, `"env":"dry_run"`) || !strings.Contains(out, `"reason":"dry_run_env"`) {
		t.Fatalf("err=%v out=%s", err, out)
	}
	out, err = runCheckAccount(t, "--env", "staging")
	if err == nil || !strings.Contains(out, `"invalid_arguments"`) {
		t.Fatalf("err=%v out=%s", err, out)
	}
}

// --type selects the market types (echoed as the selection); a value that is no market type is a usage error.
func TestCheckAccountTypeFlag(t *testing.T) {
	for args, selection := range map[string]string{"": "declared", "--type=spot,linear": "explicit", "--type=all": "all"} {
		out, err := runCheckAccount(t, strings.Fields(args)...)
		if err != nil || !strings.Contains(out, `"selection":"`+selection+`"`) || !strings.Contains(out, `"market_types":[]`) {
			t.Fatalf("%q: err=%v out=%s", args, err, out)
		}
	}
	for _, bad := range []string{"--type=futures", "--type=all,spot"} {
		out, err := runCheckAccount(t, bad)
		if err == nil || !strings.Contains(out, `"invalid_arguments"`) || strings.Contains(out, `"data"`) {
			t.Fatalf("%s: err=%v out=%s", bad, err, out)
		}
	}
}

// --ledger-exists is a tri-state: unset decides from the data directory, true/false state it, anything else is a usage error.
func TestCheckAccountLedgerExistsFlag(t *testing.T) {
	for _, value := range []string{"true", "false"} {
		out, err := runCheckAccount(t, "--ledger-exists="+value)
		if err != nil || !strings.Contains(out, `"ok":true`) {
			t.Fatalf("--ledger-exists=%s: err=%v out=%s", value, err, out)
		}
	}
	for _, bad := range []string{"--ledger-exists=yes", "--ledger-exists="} {
		out, err := runCheckAccount(t, bad)
		if err == nil || !strings.Contains(out, `"invalid_arguments"`) || strings.Contains(out, `"data"`) {
			t.Fatalf("%s: err=%v out=%s", bad, err, out)
		}
	}
}
