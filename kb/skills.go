package kb

import (
	"embed"
	"fmt"
	"strings"
)

// Skills are stored as <name>_en.md and <name>_cn.md. The English text is the default and every skill has one;
// a skill without a Chinese file serves the English text for LangCN.
//
//go:embed skills/*.md
var skills embed.FS

// ListSkills returns the names usable with GetSkill; a name is the same in every language.
func ListSkills() []string {
	entries, _ := skills.ReadDir("skills")
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		if name, ok := strings.CutSuffix(entry.Name(), "_"+LangEN+".md"); ok {
			names = append(names, name)
		}
	}
	return names
}

// GetSkill reads one embedded workflow in English by its public name.
func GetSkill(name string) (string, error) { return GetSkillIn(LangEN, name) }

// GetSkillIn reads one embedded workflow in the given language ("cn" or "en"; empty means "en").
func GetSkillIn(lang, name string) (string, error) {
	if lang != "" && lang != LangCN && lang != LangEN {
		return "", fmt.Errorf("kb: unsupported lang %q, want cn or en", lang)
	}
	for _, id := range ListSkills() {
		if name != id {
			continue
		}
		if HasSkillText(lang, id) {
			data, err := skills.ReadFile("skills/" + id + "_" + lang + ".md")
			return string(data), err
		}
		data, err := skills.ReadFile("skills/" + id + "_" + LangEN + ".md")
		return string(data), err
	}
	return "", fmt.Errorf("kb: unknown skill %q", name)
}

// HasSkillText reports whether the skill has its own text in the language.
func HasSkillText(lang, name string) bool {
	file, err := skills.Open("skills/" + name + "_" + lang + ".md")
	if err != nil {
		return false
	}
	_ = file.Close()
	return true
}

// LangOf maps a system locale such as "zh-CN" or "en_US.UTF-8" to a knowledge language: Chinese locales give
// LangCN, everything else LangEN.
func LangOf(locale string) string {
	if strings.HasPrefix(strings.ToLower(locale), "zh") {
		return LangCN
	}
	return LangEN
}

// SkillDescription returns the English front-matter description of a distributed skill, or "" if unknown.
func SkillDescription(name string) string { return skillDescriptions[name] }

var skillDescriptions = map[string]string{
	"banbot-challenge":        "Adversarial review of a Banbot backtest or research conclusion: what would overturn it, checked from the run card, orders and data.",
	"banbot-paper-graduation": "Read-only checklist of whether a Banbot paper (dry_run) robot has proven enough; it reports and never starts, stops or promotes anything.",
	"banbot-onboarding":       "First-time Banbot setup for non-technical users: detect the connection, guide the one-sentence Connect AI flow, then give a read-only demo.",
	"banbot-connect":          "Connect an AI client to Banbot research, live or fleet servers, run doctor, update or uninstall.",
	"banbot-router":           "Choose the right Banbot server and tools (research, live, fleet) for the user's intent when several are connected.",
	"banbot-risk-confirm":     "Restate, explain impact and get explicit confirmation before any Banbot write; extra rules for real accounts, approvals and the kill switch.",
	"banbot-daily-check":      "Run the daily Banbot inspection (equity, risk, abnormal orders, reconciliation, logs, data gaps) and write the daily report.",
	"banbot-review":           "Review Banbot trading results: orders, performance, attribution and comparison with backtests.",
	"banbot-troubleshoot":     "Decision tree for Banbot connection, permission, data, build, reconciliation and kill-switch problems.",
	"banbot-deploy-check":     "Checklist for taking a Banbot strategy from backtest to dry_run to a real account, including enabling real-account actions safely.",
	"banbot-factor-research":  "Research Banbot factor and statistical-arbitrage strategies: data, preflight, backtests, interpretation and robustness.",
	"banbot-data-maintenance": "Check Banbot data coverage and gaps, download missing data safely and verify the result.",
	"banbot-live-ops":         "Review Banbot live status, risks, orders, and logs. Follow the operator approval workflow for live changes.",
	"banbot-optimize":         "Plan and review Banbot parameter searches, optimization trials, rolling windows, and out-of-sample robustness.",
	"banbot-script-ops":       "Activate, roll back, disable and monitor Banbot scripts, following confirmation, approval and blocked-operation responses.",
	"banbot-script-write":     "Write, validate and trial-run Banbot JavaScript scripts for research, filters and signals, then save a version.",
	"banbot-migrate-strategy": "Migrate old-version Banbot strategy Go source to the current API with the official migrator, then build, test and backtest the result.",
	"banbot-research":         "Review Banbot strategy parameters and data coverage, plan backtests, and compare research results and assumptions.",
}
