<script lang="ts">
	/** 回测结果的“疑似失真”提示（advice 类由 AdviceBlock 显示）。文字由服务端生成，按纯文本显示。 */
	import * as m from '$lib/paraglide/messages.js';
	import { Notice, Panel } from '$lib/ui';
	import { getLocale } from '$lib/paraglide/runtime';
	import type { DistortionWarning } from './distortion';

	let { warnings }: { warnings: DistortionWarning[] } = $props();

	const tone = { high: 'error', medium: 'warn', low: 'info' } as const;
	const level = { high: m.ux3_dw_high, medium: m.ux3_dw_medium, low: m.ux3_dw_low };
	const config = (suggest: Record<string, string>) =>
		Object.entries(suggest)
			.map(([key, value]) => `${key}: ${value}`)
			.join(', ');
</script>

<Panel title={m.ux3_dw_title()} count={warnings.length}>
	<div class="flex flex-col gap-2 text-[0.8125rem]">
		{#each warnings as w (w.code)}
			<Notice tone={tone[w.severity] ?? 'warn'} title={(level[w.severity] ?? level.medium)()}>
				<p class="m-0 wrap-anywhere">
					{getLocale() === 'zh-CN' ? w.messageZh || w.message : w.message}
				</p>
				{#if w.suggest}
					<p class="m-0 wrap-anywhere">{m.ux3_dw_suggest({ config: config(w.suggest) })}</p>
				{/if}
				<code class="text-xs bb-subtle wrap-anywhere">{w.code}</code>
			</Notice>
		{/each}
	</div>
</Panel>
