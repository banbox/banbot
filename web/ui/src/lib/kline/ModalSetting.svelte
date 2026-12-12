<script lang="ts">
	import Modal from './Modal.svelte';
	import { getContext } from 'svelte';
	import * as m from '$lib/paraglide/messages.js';
	import type { Chart, Nullable } from 'klinecharts';
	import { ChartCtx, ChartSave } from './chart';
	import type { Writable } from 'svelte/store';
	import _ from 'lodash';
	import { getThemeStyles } from './coms';
	import { derived } from 'svelte/store';
	import { SvelteMap } from 'svelte/reactivity';
	import type { ChartLabel } from './labels';
	let { show = $bindable() } = $props();

	// eslint-disable-next-line @typescript-eslint/no-explicit-any -- klinecharts overlay/indicator/event payloads are untyped at this boundary
	const tmp = new SvelteMap<string, any>();
	const ctx = getContext('ctx') as Writable<ChartCtx>;
	const save = getContext('save') as Writable<ChartSave>;
	const chart = getContext('chart') as Writable<Nullable<Chart>>;

	// 样式配置选项
	type SettingLabel = {
		key: string;
		text: ChartLabel;
	};
	type SettingOption = SettingLabel &
		({ component: 'select'; dataSource: SettingLabel[] } | { component: 'switch' });
	const options: SettingOption[] = [
		{
			key: 'candle.type',
			text: 'candle_type',
			component: 'select',
			dataSource: [
				{ key: 'candle_solid', text: 'candle_solid' },
				{ key: 'candle_stroke', text: 'candle_stroke' },
				{ key: 'candle_up_stroke', text: 'candle_up_stroke' },
				{ key: 'candle_down_stroke', text: 'candle_down_stroke' },
				{ key: 'ohlc', text: 'ohlc' },
				{ key: 'area', text: 'area' }
			]
		},
		{
			key: 'candle.priceMark.last.show',
			text: 'last_price_show',
			component: 'switch'
		},
		{
			key: 'candle.priceMark.high.show',
			text: 'high_price_show',
			component: 'switch'
		},
		{
			key: 'candle.priceMark.low.show',
			text: 'low_price_show',
			component: 'switch'
		},
		{
			key: 'indicator.lastValueMark.show',
			text: 'indicator_last_value_show',
			component: 'switch'
		},
		{
			key: 'yAxis.type',
			text: 'price_axis_type',
			component: 'select',
			dataSource: [
				{ key: 'normal', text: 'normal' },
				{ key: 'percentage', text: 'percentage' },
				{ key: 'logarithm', text: 'log' }
			]
		},
		{
			key: 'yAxis.reverse',
			text: 'reverse_coordinate',
			component: 'switch'
		},
		{
			key: 'grid.show',
			text: 'grid_show',
			component: 'switch'
		}
	];

	const optKeys: Record<string, boolean> = {
		'yAxis.type': true,
		'yAxis.reverse': true
	};

	// eslint-disable-next-line @typescript-eslint/no-explicit-any -- klinecharts overlay/indicator/event payloads are untyped at this boundary
	function update(key: string, value: any) {
		// eslint-disable-next-line @typescript-eslint/no-explicit-any -- klinecharts overlay/indicator/event payloads are untyped at this boundary
		let oldVal: any = undefined;
		const isOpt = optKeys[key];
		if (isOpt) {
			oldVal = $save.options[key];
		} else {
			const style = $chart?.getStyles();
			oldVal = _.get(style, key);
		}
		if (oldVal == value) return;
		tmp.set(key, value);
		if (isOpt) {
			save.update((s) => {
				s.options[key] = value;
				return s;
			});
		} else {
			save.update((s) => {
				_.set(s.styles, key, value);
				return s;
			});
		}
		let paneOpts = undefined;
		if (key == 'yAxis.type') {
			paneOpts = { id: 'candle_pane', axis: { name: value } };
		} else if (key == 'yAxis.reverse') {
			paneOpts = { id: 'candle_pane', axis: { reverse: value } };
		}
		if (paneOpts) {
			$chart?.setPaneOptions(paneOpts);
		} else {
			$chart?.setStyles($save.styles);
		}
	}

	function click(from: string) {
		if (from === 'reset') {
			$chart?.setStyles(getThemeStyles());
			$chart?.setPaneOptions({ id: 'candle_pane', axis: { name: 'normal', reverse: false } });
			resetFromChart();
			const styles = $save.styles;
			options.forEach((it) => {
				if (!optKeys[it.key]) {
					_.unset(styles, it.key);
				}
			});
			save.update((s) => {
				s.styles = styles;
				s.options = {};
				return s;
			});
		} else {
			show = false;
		}
	}

	function resetFromChart() {
		let chartObj = $chart;
		if (!chartObj) return;
		const styles = chartObj.getStyles() ?? {};
		let paneOpt = chartObj.getPaneOptions('candle_pane');
		if (Array.isArray(paneOpt)) {
			paneOpt = paneOpt[0];
		}
		tmp.set('yAxisType', paneOpt?.axis?.name);
		tmp.set('yAxisReverse', paneOpt?.axis?.reverse);
		options.forEach((it) => {
			if (!optKeys[it.key]) {
				tmp.set(it.key, _.get(styles, it.key));
			}
		});
	}

	let chartInit = derived(ctx, ($ctx) => $ctx.initDone);
	chartInit.subscribe(resetFromChart);
</script>

<Modal title={m.settings()} width={400} bind:show {click} buttons={['confirm', 'reset']}>
	<ul class="bb-modal-bleed py-1 text-sm">
		{#each options as item, i (i)}
			{@const fieldId = `chart-setting-${i}`}
			<li class="flex min-h-10 items-center justify-between gap-4 px-4">
				<label class="min-w-0 flex-1" for={fieldId}>{m[item.text]?.()}</label>
				{#if item.component === 'select'}
					<select
						id={fieldId}
						class="select select-sm w-40 shrink-0"
						value={tmp.get(item.key)}
						onchange={(e) => update(item.key, e.currentTarget.value)}
					>
						{#each item.dataSource as option, _i (_i)}
							<option value={option.key}>{m[option.text]?.()}</option>
						{/each}
					</select>
				{:else if item.component === 'switch'}
					<input
						id={fieldId}
						type="checkbox"
						class="toggle toggle-sm shrink-0"
						checked={!!tmp.get(item.key)}
						onchange={(e) => update(item.key, e.currentTarget.checked)}
					/>
				{/if}
			</li>
		{/each}
	</ul>
</Modal>
