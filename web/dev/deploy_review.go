package dev

import (
	"fmt"
	"net"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/gofiber/fiber/v2"
	"gopkg.in/yaml.v3"
)

func inPrivateDeployDir(path, dataDir string) bool {
	if dataDir == "" {
		return false
	}
	dir, err := filepath.Abs(filepath.Join(dataDir, "deploy"))
	if err != nil {
		return false
	}
	path, err = filepath.Abs(path)
	if err != nil {
		return false
	}
	if pathWithin(path, dir) {
		return true
	}
	resolvedDir, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return false
	}
	resolved, err := filepath.EvalSymlinks(path)
	return err == nil && pathWithin(resolved, resolvedDir)
}

func deployPortCheck(port int) DeployCheck {
	listener, err := net.Listen("tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
	if err == nil {
		listener.Close()
	}
	return deployCheck("config", "deploy_dashboard_port", err == nil)
}

func (s *DevServer) previewLiveDeploy(c *fiber.Ctx) error {
	var request struct {
		ID      string `json:"id"`
		Account string `json:"account"`
		Env     string `json:"env"`
	}
	if err := deployBody(c, &request); err != nil {
		return err
	}
	if !deployAccountName.MatchString(request.Account) || (request.Env != "prod" && request.Env != "test") {
		return fiber.ErrBadRequest
	}
	d := &s.deployment
	draft := d.draft(request.ID)
	if draft == nil {
		return fiber.NewError(fiber.StatusConflict, "deploy_preflight_required")
	}
	base := d.base.Config()
	target := base.Root.Accounts[request.Account]
	if target == nil || target.NoTrade || request.Account == draft.request.Account || paperDeployAccount(request.Account, target) {
		return fiber.NewError(fiber.StatusForbidden, "deploy_live_account_required")
	}
	exchange := base.Root.Exchange.Name
	var hasCredentials bool
	if credentials := target.Exchanges[exchange]; credentials != nil {
		key := credentials.Prod
		if request.Env == "test" {
			key = credentials.Test
		}
		hasCredentials = key != nil && key.APIKey != "" && key.APISecret != ""
	}
	targetExecution, err := deployExecution(d.base, base, request.Account)
	configured := err == nil && targetExecution["funding_policy"] == "required-stream"
	for _, path := range []string{"store", "sender_lease_dir", "instruments"} {
		configured = configured && targetExecution[path] != nil
	}
	diff, err := liveDeployDiff(draft, request.Account, request.Env, exchange, hasCredentials, targetExecution)
	if err != nil {
		return fiber.ErrInternalServerError
	}
	checks := []DeployCheck{
		deployCheck("config", "deploy_live_environment", request.Env == "prod"),
		deployCheck("config", "deploy_live_execution", configured),
		deployCheck("account", "deploy_target_credentials", hasCredentials),
		{"data", "deploy_live_feed_review", "warn"},
		{"account", "deploy_live_permission_review", "warn"},
		{"account", "deploy_live_audit_review", "warn"},
	}
	return deployResponse(c, fiber.Map{"diff": diff, "checks": checks})
}

func liveDeployDiff(draft *deployDraft, account, env, exchange string, hasCredentials bool, targetExecution map[string]any) (string, error) {
	paperConfig := draft.spec.Config()
	projection := func(live bool) ([]byte, error) {
		selected, environment := draft.request.Account, "dry_run"
		accountSettings := map[string]any{"api_server": map[string]string{"role": "read", "pwd_hash": "<redacted>"}}
		execution := make(map[string]any)
		declared := paperConfig.Execution
		if live {
			selected, environment, declared = account, env, targetExecution
			accountSettings = map[string]any{}
			if hasCredentials {
				accountSettings[exchange] = map[string]any{env: map[string]string{"api_key": "<redacted>", "api_secret": "<redacted>"}}
			}
		}
		for key, value := range declared {
			switch key {
			case "hub_socket", "store", "sender_lease_dir":
				execution[key] = "<configured path>"
			default:
				execution[key] = value
			}
		}
		if live {
			execution["funding_policy"] = "required-stream"
			execution["live_provider"] = "hub"
		}
		policies := make([]any, 0, len(paperConfig.RunPolicy))
		for _, policy := range paperConfig.RunPolicy {
			policies = append(policies, map[string]string{"name": policy.Name, "account": selected})
		}
		fields := map[string]any{
			"env": environment, "accounts": map[string]any{selected: accountSettings},
			"execution": execution, "run_policy": policies,
			"api_server": map[string]any{"enable": !live},
		}
		return yaml.Marshal(fields)
	}
	paper, err := projection(false)
	if err != nil {
		return "", err
	}
	target, err := projection(true)
	if err != nil {
		return "", err
	}
	prefixLines := func(raw []byte, prefix string) string {
		return prefix + strings.ReplaceAll(strings.TrimRight(string(raw), "\n"), "\n", "\n"+prefix)
	}
	return fmt.Sprintf("--- dry_run\n+++ %s\n%s\n%s\n", env, prefixLines(paper, "- "), prefixLines(target, "+ ")), nil
}
