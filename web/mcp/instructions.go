package mcp

import "strings"

// Server instructions are sent in the initialize response. Each text, including
// restrictedNote, stays within 1500 characters.
const (
	researchInstructions = `banbot research server: write, test and compare trading strategies on local market data. Deployments started here are paper only.
Start with read-only tools: get_onboarding_status (readiness), get_strategy_research_guide and get_kb (how to write and test strategies), list_strategies, get_data_coverage, list_tasks and list_backtests (existing work). Long operations return a task ID: poll get_task.
Backtest: get_setup_yaml (local, base), backtest_preflight, submit_backtest, get_task, get_backtest_report_snapshot; configs lie over the workspace, so omit database.url and never ask for it.
Writes: applying configuration, deleting strategy files or backtest reports, data maintenance and starting or stopping a deployment first return confirmation_required: ask the user to approve at confirm_url in the Web UI, then repeat the identical call with confirm_id; never send confirm=true. Other tools that return a plan or preview: show it and confirm only after their explicit approval. Reuse an idempotency_key only to retry the identical request.
Numbers: quote returns, drawdown, trade counts and other figures only from tool results, with their task ID. Do not estimate them or recall them from memory; say when evidence is missing.
On an error, follow error.next when present.`

	liveInstructions = `banbot live server: one trading robot and the accounts you are allowed to see.
Start with read-only tools: get_bot_info, get_exec_status, get_risk_summary, get_kill_switch, get_balance, list_orders and list_operations.
Writes: order, trading switch and strategy job changes do not execute when you call them. They file an approval request that an administrator decides in the robot dashboard; never send confirm=true, and follow progress with get_operation or list_operations. A filed request is not a result. trip_kill_switch takes effect immediately and only a person can reset it. Call write tools only when the user asked for that action.
Numbers: quote balances, positions, prices and performance only from tool results, naming the account. Missing or unavailable data is not zero.
On an error, follow error.next when present.`

	fleetInstructions = `banbot fleet gateway: reads several trading robots and files approval requests on them.
Start with list_nodes: every other tool takes its node ID, and account tools take one of that node's accounts.
Offline nodes and partial results are missing data, not zero; report which nodes did not answer.
Writes: they only file an approval request on the robot, which an administrator decides in that robot's dashboard; never send confirm=true, and follow progress with get_operation or list_operations. A filed request is not a result. trip_kill_switch takes effect immediately and can only be reset on the robot. Call write tools only when the user asked for that action.
Numbers: quote figures only from tool results, naming the node and account.
On an error, follow error.next when present.`

	restrictedNote = `
This connection offers a restricted set of tools. Instructions, prompts and resources may mention tools that are not listed; those are unavailable.`
)

// SetInstructions sets the instructions advertised by transports built afterwards.
// An empty text restores the default of the server name.
func (r *Registry) SetInstructions(text string) { r.instructions = text }

func (r *Registry) serverInstructions() string {
	text := r.instructions
	if text == "" {
		switch {
		case r.serverName == ServerResearch:
			text = researchInstructions
		case r.serverName == ServerFleet:
			text = fleetInstructions
		case strings.HasPrefix(r.serverName, liveServerPrefix):
			text = liveInstructions
		}
	}
	if text != "" && r.restricted {
		text += restrictedNote
	}
	return text
}
