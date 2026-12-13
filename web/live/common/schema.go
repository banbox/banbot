package common

// Schema versions of the dashboard / statistics payloads of the bot API (/api/login and /api/bot/*). Each
// payload carries its version as the top-level `schema_version` field; the number is bumped only when a field
// is renamed, removed or changes meaning (adding a field does not bump it). The field tables live in the bandoc
// page "Dashboard & statistics API" and doc/project/08.
const (
	SchemaLogin           = 1 // POST /api/login
	SchemaBotInfo         = 1 // GET /api/bot/bot_info
	SchemaBalance         = 1 // GET /api/bot/balance, POST refresh_wallet
	SchemaAccountSnapshot = 1 // GET /api/bot/account_snapshot
	SchemaStratJobs       = 1 // GET /api/bot/stg_jobs
	SchemaTodayStats      = 1 // GET /api/bot/today_num
	SchemaStatistics      = 1 // GET /api/bot/statistics
	SchemaTaskPairs       = 1 // GET /api/bot/task_pairs
	SchemaGroupStats      = 1 // GET /api/bot/group_sta
	SchemaPerformance     = 1 // GET /api/bot/performance
)
