<script lang="ts">
	import type { OverlayEvent, OverlayFilter } from 'klinecharts';
	import { OverlayMode } from 'klinecharts';
	import { getContext } from 'svelte';
	import type { Chart } from 'klinecharts';
	import { ChartSave } from './chart';
	import type { Writable } from 'svelte/store';
	import { persisted } from 'svelte-persisted-store';
	import KlineIcon from './Icon.svelte';
	import Icon from '$lib/Icon.svelte';
	import type { Nullable } from 'klinecharts';
	import * as m from '$lib/paraglide/messages.js';
	import { derived } from 'svelte/store';
	import type { ChartCtx } from './chart';
	import _ from 'lodash';
	import { overlayMap } from './overlays';
	import { getFirstValid } from '$lib/common';
	import type { ChartLabel } from './labels';

	let popoverKey = $state('');
	let modeIcon = $state('weakMagnet');
	let mode = $state('normal');
	let lock = $state(false);
	let visiable = $state(true);
	let hisLays: string[] = $state([]); // 按创建顺序，记录所有overlay，方便删除
	let selectDraw = $state('');

	const GROUP_ID = 'drawing_tools';

	const save = getContext('save') as Writable<ChartSave>;
	const ctx = getContext('ctx') as Writable<ChartCtx>;
	const chart = getContext('chart') as Writable<Nullable<Chart>>;
	// eslint-disable-next-line @typescript-eslint/no-explicit-any -- klinecharts overlay/indicator/event payloads are untyped at this boundary
	const overlays = persisted<Record<string, Record<string, any>>>($save.key + '_overlays', {});

	function getOverlayKey(overlayId: string): string {
		const sym = $save.symbol;
		const symbol = getFirstValid([sym.shortName, sym.name, sym.ticker]);
		return `${symbol}_${$save.period.timeframe}_${overlayId}`;
	}

	type DrawOption = { key: string; text: ChartLabel };

	const singleLineOpts: DrawOption[] = [
		{ key: 'segment', text: 'segment' },
		{ key: 'arrow', text: 'arrow' },
		{ key: 'rayLine', text: 'ray_line' },
		{ key: 'straightLine', text: 'straight_line' },
		{ key: 'priceLine', text: 'price_line' },
		{ key: 'horizontalStraightLine', text: 'horizontal_straight_line' },
		{ key: 'horizontalRayLine', text: 'horizontal_ray_line' },
		{ key: 'horizontalSegment', text: 'horizontal_segment' },
		{ key: 'verticalStraightLine', text: 'vertical_straight_line' },
		{ key: 'verticalRayLine', text: 'vertical_ray_line' },
		{ key: 'verticalSegment', text: 'vertical_segment' }
	];

	const moreLineOpts: DrawOption[] = [
		{ key: 'priceChannelLine', text: 'price_channel_line' },
		{ key: 'parallelStraightLine', text: 'parallel_straight_line' }
	];

	const polygonOpts: DrawOption[] = [
		{ key: 'circle', text: 'circle' },
		{ key: 'rect', text: 'rect' },
		{ key: 'parallelogram', text: 'parallelogram' },
		{ key: 'triangle', text: 'triangle' }
	];

	const fibonacciOpts: DrawOption[] = [
		{ key: 'fibonacciLine', text: 'fibonacci_line' },
		{ key: 'fibonacciSegment', text: 'fibonacci_segment' },
		{ key: 'fibonacciCircle', text: 'fibonacci_circle' },
		{ key: 'fibonacciSpiral', text: 'fibonacci_spiral' },
		{ key: 'fibonacciSpeedResistanceFan', text: 'fibonacci_speed_resistance_fan' },
		{ key: 'fibonacciExtension', text: 'fibonacci_extension' },
		{ key: 'gannBox', text: 'gann_box' }
	];

	const waveOpts: DrawOption[] = [
		{ key: 'xabcd', text: 'xabcd' },
		{ key: 'abcd', text: 'abcd' },
		{ key: 'threeWaves', text: 'three_waves' },
		{ key: 'fiveWaves', text: 'five_waves' },
		{ key: 'eightWaves', text: 'eight_waves' },
		{ key: 'anyWaves', text: 'any_waves' }
	];

	const subMenu = $state([
		{ key: 'single-line', icon: 'segment', list: singleLineOpts },
		{ key: 'more-line', icon: 'priceChannelLine', list: moreLineOpts },
		{ key: 'polygon', icon: 'circle', list: polygonOpts },
		{ key: 'fibonacci', icon: 'fibonacciLine', list: fibonacciOpts },
		{ key: 'wave', icon: 'xabcd', list: waveOpts }
	]);

	const modes = $state<DrawOption[]>([
		{ key: 'weakMagnet', text: 'weakMagnet' },
		{ key: 'strongMagnet', text: 'strongMagnet' }
	]);

	function toolLabel(list: DrawOption[], key: string): string {
		const option = list.find((item) => item.key === key);
		return option ? m[option.text]() : key;
	}

	function clickPopoverKey(val: string) {
		if (popoverKey == val) {
			popoverKey = '';
		} else {
			popoverKey = val;
		}
	}

	// eslint-disable-next-line @typescript-eslint/no-explicit-any -- klinecharts overlay/indicator/event payloads are untyped at this boundary
	export function addOverlay(data: any) {
		let moved = false;
		const overlayClass = overlayMap[data.name] ?? {};
		const defData = {
			groupId: GROUP_ID,
			onDrawEnd: (event: OverlayEvent<unknown>) => {
				if (overlayClass.onDrawEnd) {
					overlayClass.onDrawEnd(event);
				}
				editOverlay(event.overlay);
				return true;
			},
			onPressedMoving: (event: OverlayEvent<unknown>) => {
				if (overlayClass.onPressedMoving) {
					overlayClass.onPressedMoving(event);
				}
				moved = true;
				return false;
			},
			onPressedMoveEnd: (event: OverlayEvent<unknown>) => {
				if (overlayClass.onPressedMoveEnd) {
					overlayClass.onPressedMoveEnd(event);
				}
				if (!moved) return true;
				moved = false;
				editOverlay(event.overlay);
				return true;
			},
			onSelected: (event: OverlayEvent<unknown>) => {
				if (overlayClass.onSelected) {
					overlayClass.onSelected(event);
				}
				selectDraw = event.overlay.id;
				return true;
			},
			onDeselected: (event: OverlayEvent<unknown>) => {
				if (overlayClass.onDeselected) {
					overlayClass.onDeselected(event);
				}
				selectDraw = '';
				return true;
			},
			onRemoved: (event: OverlayEvent<unknown>) => {
				if (overlayClass.onRemoved) {
					overlayClass.onRemoved(event);
				}
				overlays.update((ol) => {
					delete ol[getOverlayKey(event.overlay.id)];
					return ol;
				});
				return true;
			}
		};
		// 合并时保留原有的事件处理器
		const layId = $chart?.createOverlay(
			_.mergeWith({}, defData, data, (objValue, srcValue, key) => {
				if (key.startsWith('on') && objValue && srcValue) {
					return (event: OverlayEvent<unknown>) => {
						srcValue(event);
						return objValue(event);
					};
				}
			})
		);
		if (layId) {
			if (Array.isArray(layId)) {
				hisLays.push(...(layId as string[]));
			} else {
				hisLays.push(layId as string);
			}
		}
		return layId;
	}

	function startOverlay(val: string) {
		addOverlay({
			name: val,
			visible: visiable,
			lock: lock,
			mode: mode as OverlayMode
		});
	}

	function clickSubPopover(index: number, value: string) {
		subMenu[index].icon = value;
		startOverlay(value);
		popoverKey = '';
	}

	function clickMode() {
		let cur_mode = modeIcon;
		if (mode !== 'normal') {
			cur_mode = 'normal';
		}
		mode = cur_mode;
		$chart?.overrideOverlay({ mode: cur_mode as OverlayMode });
	}

	function clickSubMode(value: string) {
		modeIcon = value;
		mode = value;
		popoverKey = '';
		$chart?.overrideOverlay({ mode: value as OverlayMode });
	}

	function toggleLock() {
		lock = !lock;
		$chart?.overrideOverlay({ lock: lock });
	}

	function toggleVisiable() {
		visiable = !visiable;
		$chart?.overrideOverlay({ visible: visiable });
	}

	export function clickRemove() {
		let args: OverlayFilter = { groupId: GROUP_ID };
		if (selectDraw) {
			args['id'] = selectDraw;
		} else if (hisLays.length > 0) {
			args['id'] = hisLays.pop();
		}
		$chart?.removeOverlay(args);
	}

	// eslint-disable-next-line @typescript-eslint/no-explicit-any -- klinecharts overlay/indicator/event payloads are untyped at this boundary
	function editOverlay(overlay: any) {
		if (overlay.groupId !== GROUP_ID) return;
		const keys = [
			'extendData',
			'groupId',
			'id',
			'lock',
			'mode',
			'name',
			'paneId',
			'points',
			'styles',
			'totalStep',
			'visible',
			'zLevel'
		];
		const oid = getOverlayKey(overlay['id']);
		overlays.update((ol) => {
			ol[oid] = Object.fromEntries(keys.map((k) => [k, overlay[k]]));
			return ol;
		});
	}

	const clickChart = derived(ctx, ($ctx) => $ctx.clickChart);
	clickChart.subscribe(() => {
		popoverKey = '';
	});

	const cloudIndLoaded = derived(ctx, ($ctx) => $ctx.cloudIndLoaded);
	cloudIndLoaded.subscribe(() => {
		const currentPrefix = getOverlayKey('');
		Object.entries($overlays).forEach(([key, v]) => {
			if (key.startsWith(currentPrefix)) {
				addOverlay(v);
			}
		});
	});
</script>

<!--
  一个画线工具按钮。有 subItems 时右侧带展开箭头，弹出同组的其他工具。
  pressed：开关型按钮（磁吸、锁定、隐藏）的当前状态。
-->
{#snippet DrawButton(
	onClick: () => void,
	icon: string,
	label: string,
	itemKey: string = '',
	subItems: DrawOption[] = [],
	pressed: boolean | undefined = undefined
)}
	<div class="draw-item">
		<button
			type="button"
			class="draw-btn"
			class:is-on={pressed}
			title={label}
			aria-label={label}
			aria-pressed={pressed}
			onclick={onClick}
		>
			<KlineIcon name={icon} size={26} />
		</button>
		{#if subItems.length > 0}
			<button
				type="button"
				class="draw-more"
				class:is-open={popoverKey === itemKey}
				title={m.kline_more_tools()}
				aria-label="{label}: {m.kline_more_tools()}"
				aria-haspopup="menu"
				aria-expanded={popoverKey === itemKey}
				onclick={() => clickPopoverKey(itemKey)}
			>
				<Icon name="chevron-right" class="size-2.5" lineWidth="2.5" />
			</button>
			{#if itemKey === popoverKey}
				<ul class="draw-menu" role="menu">
					{#each subItems as data, _i (_i)}
						{@const current = itemKey === 'mode' ? modeIcon === data.key : icon === data.key}
						<li role="none">
							<button
								type="button"
								role="menuitem"
								class="draw-menu-item"
								class:is-on={current}
								onclick={() =>
									itemKey === 'mode'
										? clickSubMode(data.key)
										: clickSubPopover(
												subMenu.findIndex((i) => i.key === itemKey),
												data.key
											)}
							>
								<KlineIcon name={data.key} size={22} />
								<span>{m[data.text]()}</span>
							</button>
						</li>
					{/each}
				</ul>
			{/if}
		{/if}
	</div>
{/snippet}

<div
	class="draw-bar"
	role="toolbar"
	aria-orientation="vertical"
	aria-label={m.kline_toggle_drawbar()}
	onclick={(e) => e.stopPropagation()}
	onkeydown={(e) => {
		if (e.key === 'Escape' && popoverKey) {
			e.stopPropagation();
			popoverKey = '';
		}
	}}
>
	{#each subMenu as item, _i (_i)}
		{@render DrawButton(
			() => startOverlay(item.icon),
			item.icon,
			toolLabel(item.list, item.icon),
			item.key,
			item.list
		)}
	{/each}

	<span class="draw-sep"></span>

	{@render DrawButton(() => startOverlay('ruler'), 'ruler', m.kline_ruler())}

	<span class="draw-sep"></span>

	{@render DrawButton(
		clickMode,
		modeIcon,
		`${m.kline_magnet()}: ${toolLabel(modes, modeIcon)}`,
		'mode',
		modes,
		mode === modeIcon
	)}
	{@render DrawButton(
		toggleLock,
		lock ? 'lock' : 'unlock',
		lock ? m.kline_unlock_drawings() : m.kline_lock_drawings(),
		'',
		[],
		lock
	)}
	{@render DrawButton(
		toggleVisiable,
		visiable ? 'visible' : 'invisible',
		visiable ? m.kline_hide_drawings() : m.kline_show_drawings(),
		'',
		[],
		!visiable
	)}

	<span class="draw-sep"></span>

	{@render DrawButton(clickRemove, 'remove', m.kline_remove_drawing())}
</div>

<style>
	.draw-bar {
		display: flex;
		flex-direction: column;
		align-items: center;
		gap: 0.125rem;
		flex: none;
		width: 2.75rem;
		height: 100%;
		padding-block: 0.25rem;
		border-right: 1px solid var(--color-base-300);
		background: var(--color-base-100);
	}
	.draw-item {
		position: relative;
		display: flex;
		align-items: center;
		justify-content: center;
		width: 100%;
	}
	.draw-btn {
		display: flex;
		align-items: center;
		justify-content: center;
		width: 2rem;
		height: 2rem;
		border-radius: var(--radius-field);
		color: var(--bb-muted);
		cursor: pointer;
		transition:
			background-color 150ms var(--bb-ease),
			color 150ms var(--bb-ease);
	}
	.draw-btn:hover {
		background: var(--bb-hover);
		color: var(--color-base-content);
	}
	.draw-btn.is-on,
	.draw-btn.is-on:hover {
		background: var(--bb-selected);
		color: var(--bb-link);
	}
	/* 展开同组工具的箭头：悬停或键盘聚焦到该组时出现 */
	.draw-more {
		position: absolute;
		top: 0;
		right: 0;
		display: flex;
		align-items: center;
		justify-content: center;
		width: 0.625rem;
		height: 2rem;
		border-radius: 2px 0 0 2px;
		color: var(--bb-subtle);
		opacity: 0;
		cursor: pointer;
		transition:
			opacity 150ms var(--bb-ease),
			background-color 150ms var(--bb-ease);
	}
	.draw-item:hover .draw-more,
	.draw-item:focus-within .draw-more,
	.draw-more.is-open {
		opacity: 1;
	}
	.draw-more:hover,
	.draw-more.is-open {
		background: var(--bb-hover);
		color: var(--color-base-content);
	}
	@media (hover: none) {
		.draw-more {
			opacity: 1;
		}
	}
	.draw-sep {
		flex: none;
		width: 1.5rem;
		height: 1px;
		margin-block: 0.25rem;
		background: var(--color-base-300);
	}
	.draw-menu {
		position: absolute;
		top: 0;
		left: calc(100% + 0.25rem);
		z-index: 30;
		min-width: 11rem;
		padding: 0.25rem;
		border: 1px solid var(--color-base-300);
		border-radius: var(--radius-box);
		background: var(--color-base-100);
		box-shadow: 0 10px 28px -10px rgb(0 0 0 / 0.3);
		white-space: nowrap;
	}
	:global(:root[data-theme='dark']) .draw-menu {
		background: var(--color-base-200);
	}
	.draw-menu-item {
		display: flex;
		align-items: center;
		gap: 0.5rem;
		width: 100%;
		height: 2rem;
		padding-inline: 0.375rem 0.75rem;
		border-radius: var(--radius-field);
		font-size: 0.8125rem;
		text-align: left;
		cursor: pointer;
	}
	.draw-menu-item:hover {
		background: var(--bb-hover);
	}
	.draw-menu-item.is-on {
		background: var(--bb-selected);
		color: var(--bb-link);
	}
</style>
