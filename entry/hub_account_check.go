package entry

import (
	"errors"
	"fmt"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/entry/preflight"
	"github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// verifyHubProductionAccount runs the startup account checks for a
// production Hub account before any adapter, ledger or order path exists.
//
// Hard errors: missing trade permission (when the venue reports it), failing
// balance/access calls, and a position mode the account's position policy
// (HubAccountConfig.PositionMode, the same preflight.EvaluatePositionMode the
// embedded start and `tool check-account` apply) does not accept. Withdraw
// permission and missing IP restriction are only logged as warnings. An
// exchange that cannot report account access is treated as the in-process path
// treats it: the unknown capability does not block registration (the adapter
// still rejects a venue position of the wrong shape). Settled cash versus
// declared strategy capital is enforced by BootstrapCapital on first
// registration, so it is not repeated. Dry-run accounts have no credentials and
// are never checked.
func verifyHubProductionAccount(exchange banexg.Venue, request hub.HubAccountRegistration, credential *config.AccountConfig, exchangeName, positionPolicy string) error {
	if !core.RealEnv(request.Env) {
		return nil
	}
	if exchange == nil {
		return errors.New("hub: account check requires an exchange session")
	}
	account := request.Account.Account
	report := preflight.CheckAccount(exchange, account, nil, []string{request.Account.SettlementDomain}, false, positionPolicy)
	secrets := hubSecretStrings(credential, exchangeName, request.Env)
	errorsOut := make([]string, 0, len(report.Errors)+1)
	for _, msg := range report.Errors {
		errorsOut = append(errorsOut, redactSecrets(msg, secrets))
	}
	for _, warn := range report.Warns {
		log.Warn("hub account check", zap.String("account", account), zap.String("warn", redactSecrets(warn, secrets)))
	}
	if len(errorsOut) > 0 {
		return fmt.Errorf("hub: account check failed for %s: %s", account, strings.Join(errorsOut, "; "))
	}
	return nil
}

func hubSecretStrings(credential *config.AccountConfig, exchangeName, env string) []string {
	if credential == nil {
		return nil
	}
	secret := credential.Secret(exchangeName, env)
	// every secret of the block: key, secret, password, token and the venue-specific extras
	return append([]string{secret.APIKey, secret.APISecret}, secret.SecretValues()...)
}

func redactSecrets(text string, secrets []string) string {
	for _, secret := range secrets {
		if secret != "" {
			text = strings.ReplaceAll(text, secret, "[redacted]")
		}
	}
	return text
}
