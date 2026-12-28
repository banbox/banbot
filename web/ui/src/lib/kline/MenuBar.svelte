<script lang="ts">
	import { getContext } from 'svelte';
	import type { Chart, Nullable } from 'klinecharts';
	import KlineIcon from './Icon.svelte';
	import Icon from '$lib/Icon.svelte';
	import { setThemeMode } from '$lib/stores/theme';
	import { browser } from '$app/env';
	import type { Writable } from 'svelte/store';
	import { ChartSave, ChartCtx } from './chart';
	import { chartPalette, GetNumberDotOffset, makePeriod } from './coms';
	import { secsToTF } from '../dateutil';
	import { derived } from 'svelte/store';
	import * as m from '$lib/paraglide/messages.js';
	import { localizeHref } from '$lib/paraglide/runtime';
	import Papa from 'papaparse';
	import ModalSymbol from './ModalSymbol.svelte';
	import ModalPeriod from './ModalPeriod.svelte';
	import ModalIndSearch from './ModalIndSearch.svelte';
	import ModalIndCfg from './ModalIndCfg.svelte';
	import ModalSetting from './ModalSetting.svelte';
	import ModalScreenShot from './ModalScreenShot.svelte';
	import ModalTimezone from './ModalTimezone.svelte';
	// Props
	let { homeLink = false, onTable }: { homeLink?: boolean; onTable: () => void } = $props();

	// Context
	const chart = getContext('chart') as Writable<Nullable<Chart>>;
	const ctx = getContext('ctx') as Writable<ChartCtx>;
	const save = getContext('save') as Writable<ChartSave>;
	const holdLoads = getContext('holdLoads') as (name: string) => void;

	function isFullscreen() {
		if (!browser) return false;
		// eslint-disable-next-line @typescript-eslint/no-explicit-any -- klinecharts overlay/indicator/event payloads are untyped at this boundary
		let doc = document as any;
		let fullscreenElement =
			doc.fullscreenElement ||
			doc.mozFullScreenElement ||
			doc.webkitFullscreenElement ||
			doc.msFullscreenElement;

		return fullscreenElement != undefined;
	}

	// State
	let fullScreen = $state(isFullscreen());
	let showSymbolModal = $state(false);
	let showPeriodModal = $state(false);
	let showIndSearchModal = $state(false);
	let showSettingModal = $state(false);
	let showScreenShotModal = $state(false);
	let showTimezoneModal = $state(false);
	let screenShotUrl = $state('');
	let showName = $state('');

	let fileRef = $state<HTMLInputElement>();
	let periodBarRef: HTMLElement;

	const ticker = derived(save, ($save) => $save.symbol.ticker);
	ticker.subscribe(() => {
		showName = $save.symbol.ticker;
	});
	const name = derived(save, ($save) => $save.symbol.name);
	name.subscribe(() => {
		if ($save.symbol.name) {
			showName = $save.symbol.name;
		}
	});
	const shortName = derived(save, ($save) => $save.symbol.shortName);
	shortName.subscribe(() => {
		if ($save.symbol.shortName) {
			showName = $save.symbol.shortName;
		}
	});

	// 图表跟随界面主题，这里切换的是整个界面的明暗
	function toggleTheme() {
		setThemeMode(chartPalette().theme === 'dark' ? 'light' : 'dark');
	}

	// 工具条上直接可点的常用周期，其余在周期弹窗里
	const quickPeriods = ['1m', '5m', '15m', '1h', '4h', '1d', '1w'];
	const inQuick = $derived(quickPeriods.includes($save.period.timeframe));

	function pickPeriod(timeframe: string) {
		if (timeframe === $save.period.timeframe) return;
		$save.period = makePeriod(timeframe);
	}

	function clickLoadData() {
		$ctx.timeStart = 0;
		$ctx.timeEnd = 0;
		$ctx.fireOhlcv += 1;
	}

	// Enter or leaving a changed input commits it, including the short forms that are not acted on
	// while being typed. A load already made for the same text is not repeated.
	function commitDates() {
		$ctx.commitDates += 1;
	}

	function loadDataFile(e: Event & { currentTarget: HTMLInputElement }) {
		const file = e.currentTarget.files?.[0];
		if (!file) return;
		const name = file.name.split('.')[0];

		Papa.parse(file, {
			skipEmptyLines: true,
			complete: (result) => {
				const karr = result.data.map((data) => ({
					timestamp: parseInt(data[0]),
					open: parseFloat(data[1]),
					high: parseFloat(data[2]),
					low: parseFloat(data[3]),
					close: parseFloat(data[4]),
					volume: parseFloat(data[5])
				}));

				showName = name;
				if (karr.length > 1) {
					const lastIdx = karr.length - 1;
					const min_intv = Math.min(
						karr[1].timestamp - karr[0].timestamp,
						karr[lastIdx].timestamp - karr[lastIdx - 1].timestamp
					);
					$save.period = makePeriod(secsToTF(min_intv / 1000));
				}
				// the file's bars must not be replaced by the reload its period change would start
				holdLoads(name);
				if (karr.length > 0) {
					const pricePrec =
						GetNumberDotOffset(Math.min(karr[0].low, karr[karr.length - 1].low)) + 3;
					$chart?.setPrecision({ price: pricePrec, volume: 0 });
				}
				$chart?.applyNewData(karr, false);
				$ctx.loadingKLine = false;
				$ctx.klineLoaded += 1;
			}
		});
	}

	function clickScreenShot() {
		const bgColor = chartPalette().bg;
		screenShotUrl = $chart?.getConvertPictureUrl(true, 'jpeg', bgColor) ?? '';
		showScreenShotModal = true;
	}

	function enterFullscreen() {
		if (!browser) return;
		// eslint-disable-next-line @typescript-eslint/no-explicit-any -- klinecharts overlay/indicator/event payloads are untyped at this boundary
		let elem = (periodBarRef.closest('.kline-main') ?? periodBarRef.parentElement) as any;
		if (!elem) return;
		if (elem.requestFullscreen) {
			elem.requestFullscreen();
		} else if (elem.mozRequestFullScreen) {
			/* Firefox */
			elem.mozRequestFullScreen();
		} else if (elem.webkitRequestFullscreen) {
			/* Chrome, Safari and Opera */
			elem.webkitRequestFullscreen();
		} else if (elem.msRequestFullscreen) {
			/* IE/Edge */
			elem.msRequestFullscreen();
		}
	}

	function exitFullscreen() {
		if (!browser) return;
		// eslint-disable-next-line @typescript-eslint/no-explicit-any -- klinecharts overlay/indicator/event payloads are untyped at this boundary
		let elem = document as any;
		const doExit =
			elem.exitFullscreen ??
			elem.mozCancelFullScreen ??
			elem.webkitExitFullscreen ??
			elem.msExitFullscreen;
		doExit.call(elem);
	}

	function toggleFullscreen() {
		if (fullScreen) {
			exitFullscreen();
		} else {
			enterFullscreen();
		}
	}

	// 用 Esc 退出全屏时浏览器不会经过上面的按钮，这里统一同步状态
	function syncFullscreen() {
		fullScreen = isFullscreen();
		setTimeout(() => {
			$chart?.resize();
		}, 100);
	}

	function toggleLeftBar() {
		$save.showDrawBar = !$save.showDrawBar;
		setTimeout(() => {
			$chart?.resize();
		}, 0);
	}
</script>

<svelte:document onfullscreenchange={syncFullscreen} />

{#snippet IconButton(
	onClick: () => void,
	icon: string,
	label: string,
	pressed: boolean | undefined = undefined
)}
	<button
		type="button"
		class="btn btn-ghost btn-sm btn-square"
		title={label}
		aria-label={label}
		aria-pressed={pressed}
		onclick={onClick}
	>
		<KlineIcon name={icon} size={18} />
	</button>
{/snippet}

<ModalSymbol bind:show={showSymbolModal} />
<ModalPeriod bind:show={showPeriodModal} />
<ModalIndSearch bind:show={showIndSearchModal} />
<ModalIndCfg bind:show={$ctx.modalIndCfg} />
<ModalSetting bind:show={showSettingModal} />
<ModalScreenShot bind:show={showScreenShotModal} bind:url={screenShotUrl} />
<ModalTimezone bind:show={showTimezoneModal} />

<div bind:this={periodBarRef} class="kl-bar-wrap">
	<div class="kl-bar" role="toolbar" aria-label={m.kline()}>
		{#if homeLink}
			<a
				href={localizeHref('/')}
				class="btn btn-ghost btn-sm btn-square"
				aria-label={m.home()}
				title={m.home()}
			>
				<img src="/favicon.png" alt="" class="size-5 rounded-sm" />
			</a>
		{/if}
		<button
			type="button"
			class="btn btn-ghost btn-sm btn-square"
			class:is-on={$save.showDrawBar}
			title={m.kline_toggle_drawbar()}
			aria-label={m.kline_toggle_drawbar()}
			aria-pressed={$save.showDrawBar}
			onclick={toggleLeftBar}
		>
			<Icon name="panel-left" class="size-[1.125rem]" />
		</button>

		<span class="kl-sep"></span>

		<input
			type="file"
			bind:this={fileRef}
			class="hidden"
			accept="text/csv"
			onchange={loadDataFile}
		/>
		<button type="button" class="btn btn-ghost btn-sm" onclick={() => fileRef?.click()}
			>{m.open()}</button
		>

		<button
			type="button"
			class="btn btn-ghost btn-sm max-w-56 gap-1.5 font-semibold"
			title={m.symbol_search()}
			aria-haspopup="dialog"
			onclick={() => (showSymbolModal = true)}
		>
			<Icon name="search" class="size-4 shrink-0 bb-subtle" />
			<span class="truncate">{showName}</span>
		</button>

		<span class="kl-sep"></span>

		<div class="kl-quick">
			{#each quickPeriods as timeframe, _i (_i)}
				<button
					type="button"
					class="btn btn-ghost btn-sm px-2"
					class:is-on={timeframe === $save.period.timeframe}
					aria-pressed={timeframe === $save.period.timeframe}
					onclick={() => pickPeriod(timeframe)}>{timeframe}</button
				>
			{/each}
		</div>
		<button
			type="button"
			class="btn btn-ghost btn-sm gap-0.5 px-1.5"
			class:is-on={!inQuick}
			class:kl-period-compact={inQuick}
			title={m.kline_more_periods()}
			aria-haspopup="dialog"
			onclick={() => (showPeriodModal = true)}
		>
			<!-- the name starts with whatever text is visible: the period, or nothing when it is hidden -->
			<span class="kl-period-current">{$save.period.timeframe}</span>
			<span class="sr-only">{m.kline_more_periods()}</span>
			<Icon name="chevron-down" class="size-3.5" />
		</button>

		<span class="kl-sep"></span>
		<div class="flex items-center gap-0.5">
			<input
				bind:value={$save.dateStart}
				onchange={commitDates}
				placeholder="YYYYMMDD"
				aria-label={m.kline_date_start()}
				title={m.kline_date_start()}
				aria-invalid={$ctx.rangeError ? 'true' : undefined}
				class="input input-sm w-26 tabular-nums"
				inputmode="numeric"
				autocomplete="off"
			/>
			<input
				bind:value={$save.dateEnd}
				onchange={commitDates}
				placeholder={m.kline_date_latest()}
				aria-label={m.kline_date_end()}
				title={m.kline_date_end_hint()}
				aria-invalid={$ctx.rangeError ? 'true' : undefined}
				class="input input-sm w-26 tabular-nums"
				inputmode="numeric"
				autocomplete="off"
			/>
			<button type="button" class="btn btn-primary btn-sm" onclick={clickLoadData}
				>{m.load()}</button
			>
			{#if $ctx.rangeError}
				<span class="px-1 text-xs text-error" role="alert">{$ctx.rangeError}</span>
			{/if}
		</div>

		<span class="kl-sep"></span>

		<button
			type="button"
			class="btn btn-ghost btn-sm gap-1.5 px-2"
			aria-haspopup="dialog"
			title={m.indicator()}
			onclick={() => (showIndSearchModal = true)}
		>
			<KlineIcon name="indicator" size={18} />
			<span class="hidden sm:inline">{m.indicator()}</span>
		</button>
		{@render IconButton(() => (showTimezoneModal = true), 'timezone', m.timezone())}
		{@render IconButton(() => (showSettingModal = true), 'setting', m.setting())}

		<span class="ml-auto"></span>

		<button type="button" class="btn btn-ghost btn-sm px-2" aria-haspopup="dialog" onclick={onTable}
			>{m.a11y2_chart_table()}</button
		>

		{@render IconButton(clickScreenShot, 'screenShot', m.screenshot())}
		{@render IconButton(
			toggleFullscreen,
			fullScreen ? 'exitFullScreen' : 'fullScreen',
			fullScreen ? m.kline_exit_fullscreen() : m.kline_fullscreen(),
			fullScreen
		)}
		{@render IconButton(toggleTheme, 'theme', m.theme())}
	</div>
</div>

<style>
	/* 按工具条自身宽度响应（图表可能嵌在带侧栏的页面里），不看视口 */
	.kl-bar-wrap {
		flex: none;
		width: 100%;
		container-type: inline-size;
	}
	.kl-bar {
		display: flex;
		flex-wrap: wrap;
		align-items: center;
		gap: 0.25rem 0.125rem;
		min-height: 2.5rem;
		padding: 0.25rem;
		border-bottom: 1px solid var(--color-base-300);
		background: var(--color-base-100);
		font-size: 0.8125rem;
	}
	.kl-bar > :global(*) {
		flex-shrink: 0;
	}
	.kl-sep {
		width: 1px;
		height: 1.25rem;
		margin-inline: 0.25rem;
		background: var(--color-base-300);
	}
	.kl-bar .btn {
		font-size: 0.8125rem;
	}
	/* 当前周期、已展开的画线栏 */
	.kl-bar .btn.is-on,
	.kl-bar .btn.is-on:hover {
		background: var(--bb-selected);
		color: var(--bb-link);
	}
	/* 常用周期只在工具条足够宽时直接列出；较窄时由周期按钮显示当前周期 */
	.kl-quick {
		display: none;
		align-items: center;
		gap: 0.125rem;
	}
	.kl-bar .btn.kl-period-compact {
		background: var(--bb-selected);
		color: var(--bb-link);
	}
	@container (min-width: 78rem) {
		.kl-quick {
			display: flex;
		}
		.kl-bar .btn.kl-period-compact {
			background: transparent;
			color: inherit;
		}
		.kl-bar .btn.kl-period-compact:hover {
			background: var(--bb-hover);
		}
		.kl-period-compact .kl-period-current {
			display: none;
		}
	}
</style>
