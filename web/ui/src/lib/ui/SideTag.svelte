<script lang="ts">
	/**
	 * 方向标签：long/buy 用涨色，short/sell 用跌色，始终带文字。
	 *   <SideTag side={order.side} />            做多 / 做空 / 买入 / 卖出
	 *   <SideTag side="long" compact />          多 / 空（长文案放不下时）
	 * 无法识别的原值按原文显示为中性。
	 */
	import * as m from '$lib/paraglide/messages.js';
	import { normalizeSide } from './status';

	interface Props {
		side: string | null | undefined;
		compact?: boolean;
		class?: string;
	}
	let { side, compact = false, class: classes = '' }: Props = $props();
	const key = $derived(normalizeSide(side));
	const text = $derived(
		key === 'long'
			? compact
				? m.long()
				: m.ui_side_long()
			: key === 'short'
				? compact
					? m.short()
					: m.ui_side_short()
				: key === 'buy'
					? m.ui_side_buy()
					: key === 'sell'
						? m.ui_side_sell()
						: String(side ?? '-')
	);
	const up = $derived(key === 'long' || key === 'buy');
	const down = $derived(key === 'short' || key === 'sell');
</script>

<span class="bb-side {classes}" class:is-up={up} class:is-down={down}>{text}</span>

<style>
	.bb-side {
		display: inline-flex;
		align-items: center;
		padding: 0 0.375rem;
		border-radius: 0.1875rem;
		background: var(--color-base-200);
		color: var(--bb-muted);
		font-size: var(--text-caption);
		font-weight: 600;
		line-height: 1.25rem;
		white-space: nowrap;
	}
	.bb-side.is-up {
		background: color-mix(in oklab, var(--bb-up) 14%, transparent);
		color: var(--bb-up);
	}
	.bb-side.is-down {
		background: color-mix(in oklab, var(--bb-down) 14%, transparent);
		color: var(--bb-down);
	}
</style>
