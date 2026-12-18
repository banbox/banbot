<script lang="ts">
	/**
	 * 账户环境标签：prod（实盘，红色强调）、dry_run（模拟盘）、test（测试网）。
	 *   <EnvBadge env={acc.env} />
	 * 接受 prod/live/production、dry_run/paper、test/testnet 等原值；无法识别时显示原文。
	 */
	import * as m from '$lib/paraglide/messages.js';
	import { normalizeEnv } from './status';

	interface Props {
		env: string | null | undefined;
		compact?: boolean;
		class?: string;
	}
	let { env, compact = false, class: classes = '' }: Props = $props();
	const key = $derived(normalizeEnv(env));
	const text = $derived(
		key === 'prod'
			? m.env_prod()
			: key === 'dry_run'
				? m.env_dry_run()
				: key === 'test'
					? m.env_test()
					: String(env ?? '-')
	);
</script>

<span
	class="bb-env-badge {compact ? 'is-compact' : ''} {classes}"
	class:is-prod={key === 'prod'}
	class:is-test={key === 'test'}
>
	{text}
</span>

<style>
	.bb-env-badge {
		display: inline-flex;
		align-items: center;
		flex: none;
		padding: 0 0.375rem;
		border-radius: 0.1875rem;
		background: var(--color-base-200);
		color: var(--bb-muted);
		font-size: 0.75rem;
		font-weight: 600;
		line-height: 1.375rem;
		white-space: nowrap;
	}
	.bb-env-badge.is-compact {
		font-size: 0.6875rem;
		line-height: 1.25rem;
	}
	.bb-env-badge.is-prod {
		background: color-mix(in oklab, var(--bb-down) 14%, transparent);
		color: var(--bb-down);
	}
	.bb-env-badge.is-test {
		background: color-mix(in oklab, var(--color-warning) 16%, transparent);
		color: var(--color-warning);
	}
</style>
