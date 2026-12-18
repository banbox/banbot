<script lang="ts">
	/**
	 * 骨架占位，加载中代替空白或 spinner。
	 *   <Skeleton />                          3 行文字
	 *   <Skeleton lines={5} />
	 *   <Skeleton variant="kpis" count={4} /> 与 bb-kpis 同形的指标卡占位
	 *   <Skeleton variant="rows" rows={6} cols={5} />   表格行占位（放进 Panel flush）
	 * 对读屏器是 role=status + aria-busy；动画遵循 prefers-reduced-motion。
	 */
	import * as m from '$lib/paraglide/messages.js';

	interface Props {
		variant?: 'lines' | 'kpis' | 'rows';
		lines?: number;
		count?: number;
		rows?: number;
		cols?: number;
		class?: string;
	}
	let {
		variant = 'lines',
		lines = 3,
		count = 4,
		rows = 5,
		cols = 4,
		class: classes = ''
	}: Props = $props();
	const range = (n: number) => Array.from({ length: n }, (_, i) => i);
	const widths = ['92%', '78%', '85%', '64%', '90%'];
</script>

<div class="bb-skeleton {classes}" role="status" aria-busy="true" aria-label={m.ui_loading()}>
	{#if variant === 'kpis'}
		<div class="bb-kpis">
			{#each range(count) as i (i)}
				<div class="bb-kpi">
					<span class="bb-skel" style="width:40%;height:0.75rem"></span>
					<span class="bb-skel" style="width:65%;height:1.25rem;margin-top:0.25rem"></span>
				</div>
			{/each}
		</div>
	{:else if variant === 'rows'}
		<div class="bb-skel-rows">
			{#each range(rows) as r (r)}
				<div class="bb-skel-row" style="grid-template-columns:repeat({cols},minmax(0,1fr))">
					{#each range(cols) as c (c)}
						<span class="bb-skel" style="width:{widths[(r + c) % widths.length]}"></span>
					{/each}
				</div>
			{/each}
		</div>
	{:else}
		<div class="bb-skel-lines">
			{#each range(lines) as i (i)}
				<span class="bb-skel" style="width:{widths[i % widths.length]}"></span>
			{/each}
		</div>
	{/if}
</div>

<style>
	.bb-skel-lines {
		display: flex;
		flex-direction: column;
		gap: 0.625rem;
	}
	.bb-skel-rows {
		display: flex;
		flex-direction: column;
	}
	.bb-skel-row {
		display: grid;
		gap: 1rem;
		padding: 0.625rem 0.75rem;
		border-bottom: 1px solid var(--color-base-300);
	}
	.bb-skel-row:last-child {
		border-bottom: 0;
	}
</style>
