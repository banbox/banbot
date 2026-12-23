// The deployment manager reports a run as fixed English sentences (web/workspace/deploy); the page shows
// them in the UI language. Text that is not listed here is kept as received.
export const RUN_SENTENCES = [
	['Waiting for the deployment dashboard.', 'deploy_log_waiting'],
	['Deployment process started.', 'deploy_log_started'],
	['Graceful stop requested.', 'deploy_log_stopping'],
	['Deployment process stopped.', 'deploy_log_stopped'],
	['Deployment process exited.', 'deploy_log_exited'],
	['Deployment failed.', 'deploy_log_failed'],
	['Could not save terminal status.', 'deploy_log_save_failed'],
	['Dashboard port is already in use.', 'deploy_log_port'],
	['Dashboard listener failed.', 'deploy_log_listener'],
	['Dashboard assets could not be loaded.', 'deploy_log_assets'],
	['Execution Hub connection or registration failed.', 'deploy_log_hub'],
	['Database connection failed.', 'deploy_log_db'],
	['Robot configuration or strategy was rejected.', 'deploy_log_config'],
	['Robot encountered a panic.', 'deploy_log_panic'],
	['deployment dashboard startup timed out', 'deploy_err_timeout'],
	[
		'The previous web supervisor did not record an exit. Child process state is unknown.',
		'deploy_err_unknown_exit'
	],
	['deployment failed', 'deploy_err_failed'],
	['deployment process ended abnormally', 'deploy_err_abnormal'],
	['cannot prepare dashboard assets', 'deploy_err_assets'],
	['cannot write deployment configuration', 'deploy_err_config'],
	['cannot record deployment start', 'deploy_err_record'],
	['deployment binary revision changed', 'deploy_err_revision'],
	['cannot launch deployment process', 'deploy_err_launch']
] as const;

export type RunTextKey = (typeof RUN_SENTENCES)[number][1] | 'deploy_log_exit_code';

export function localizeRunText(
	text: string,
	say: (key: RunTextKey, args?: { code: string }) => string
): string {
	// longest first: "deployment failed" is also part of longer sentences
	let out = text.replace(/Exit code (-?\d+)\./g, (_, code) =>
		say('deploy_log_exit_code', { code })
	);
	for (const [sentence, key] of [...RUN_SENTENCES].sort((a, b) => b[0].length - a[0].length))
		out = out.replaceAll(sentence, () => say(key));
	return out;
}
