<script lang="ts" module>
	export interface NavItem {
		href: string;
		label: string;
		icon: string;
		badge?: number;
		external?: boolean;
	}
	export interface NavGroup {
		label: string;
		items: NavItem[];
	}
</script>

<script lang="ts">
	import type { Snippet } from 'svelte';
	import { onMount, tick } from 'svelte';
	import { MediaQuery } from 'svelte/reactivity';
	import { focusables } from './a11y';
	import { page } from '$app/state';
	import Icon from '$lib/Icon.svelte';
	import * as m from '$lib/paraglide/messages.js';

	interface Props {
		groups: NavGroup[];
		homeHref: string;
		/** 侧栏折叠状态的本地存储键，两端各用一个 */
		storageKey: string;
		hideTopbar?: boolean;
		collapsed?: boolean;
		topStart?: Snippet;
		topEnd?: Snippet;
		topProgress?: Snippet;
		railTop?: Snippet<[boolean]>;
		/** 「跳到主要内容」之后的额外跳转链接，如直达暂停/平仓 */
		skipLinks?: { href: string; label: string; onfollow: (event: MouseEvent) => void }[];
		children: Snippet;
	}
	let {
		groups,
		homeHref,
		storageKey,
		hideTopbar = false,
		collapsed = $bindable(false),
		topStart,
		topEnd,
		topProgress,
		railTop,
		skipLinks = [],
		children
	}: Props = $props();

	let drawer = $state(false);
	const mobile = new MediaQuery('max-width: 767px');
	let rail = $state<HTMLElement>();
	let toggleButton = $state<HTMLButtonElement>();
	let main = $state<HTMLDivElement>();
	const drawerOpen = $derived(drawer && mobile.current);

	// 手机抽屉打开后焦点进入导航；关闭时还给开关按钮
	$effect(() => {
		if (!drawerOpen || !rail) return;
		const node = rail;
		const timer = setTimeout(() => {
			(node.querySelector<HTMLElement>('[aria-current="page"]') ?? focusables(node)[0])?.focus();
		}, 30);
		return () => {
			clearTimeout(timer);
			if (node.contains(document.activeElement)) void tick().then(() => toggleButton?.focus());
		};
	});

	function skipToContent(event: MouseEvent) {
		event.preventDefault();
		const target = main?.querySelector<HTMLElement>('main') ?? main;
		if (!target) return;
		target.tabIndex = -1;
		target.focus();
	}

	const normalize = (path: string) => path.split(/[?#]/)[0].replace(/\/+$/, '') || '/';
	// 取最长前缀匹配，保证 /data 与 /data/series 只高亮一个
	const activeHref = $derived.by(() => {
		const current = normalize(page.url.pathname);
		let best = '';
		for (const group of groups) {
			for (const item of group.items) {
				if (item.external) continue;
				const target = normalize(item.href);
				const hit =
					current === target ||
					(target !== normalize(homeHref) && current.startsWith(target + '/'));
				if (hit && target.length > best.length) best = target;
			}
		}
		return best;
	});

	function toggle() {
		if (mobile.current) {
			drawer = !drawer;
			return;
		}
		collapsed = !collapsed;
		try {
			localStorage.setItem(storageKey, collapsed ? '1' : '0');
		} catch {
			/* 存储不可用时仅本次生效 */
		}
		// 图表依赖窗口尺寸事件重新布局
		setTimeout(() => window.dispatchEvent(new Event('resize')), 220);
	}

	onMount(() => {
		try {
			collapsed = localStorage.getItem(storageKey) === '1';
		} catch {
			/* 同上 */
		}
	});

	$effect(() => {
		void page.url.pathname;
		drawer = false;
	});
</script>

<svelte:window
	onkeydown={(event) => {
		if (event.key === 'Escape' && drawer) drawer = false;
	}}
/>

<div class="bb-shell" class:is-collapsed={collapsed} class:is-drawer={drawer}>
	<nav aria-label={m.a11y_skip_links()}>
		<a class="bb-skip" href="#bb-content" onclick={skipToContent}>{m.a11y_skip_to_content()}</a>
		{#each skipLinks as link (link.href)}
			<a class="bb-skip" href={link.href} onclick={link.onfollow}>{link.label}</a>
		{/each}
	</nav>
	<button
		type="button"
		class="bb-scrim"
		aria-label={m.close()}
		tabindex="-1"
		onclick={() => (drawer = false)}
	></button>

	<aside class="bb-rail" bind:this={rail} aria-label={m.a11y_sidebar()}>
		<div class="bb-brand">
			<a href={homeHref} aria-label="Banbot">
				<img src="/banbot.png" alt="Banbot" class="bb-logo-full" />
				<img src="/favicon.png" alt="Banbot" class="bb-logo-mark" />
			</a>
		</div>
		{#if railTop}<div class="bb-rail-top">{@render railTop(collapsed)}</div>{/if}
		<nav class="bb-nav" aria-label={m.nav_main()}>
			{#each groups as group (group.label)}
				<div class="bb-nav-group">
					<div class="bb-nav-label">{group.label}</div>
					<ul>
						{#each group.items as item (item.href)}
							{@const active = !item.external && normalize(item.href) === activeHref}
							<li>
								<a
									href={item.href}
									class="bb-nav-item"
									class:is-active={active}
									aria-current={active ? 'page' : undefined}
									aria-label={item.badge
										? `${item.label} ${item.badge > 99 ? '99+' : item.badge}`
										: item.label}
									title={collapsed ? item.label : undefined}
									target={item.external ? '_blank' : undefined}
									rel={item.external ? 'noreferrer' : undefined}
								>
									<span class="bb-nav-icon">
										<Icon name={item.icon} class="size-[1.125rem]" />
										{#if item.badge}<span class="bb-nav-dot" aria-hidden="true"></span>{/if}
									</span>
									<span class="bb-nav-text">{item.label}</span>
									{#if item.badge}<span class="bb-nav-badge" aria-hidden="true"
											>{item.badge > 99 ? '99+' : item.badge}</span
										>{/if}
									{#if item.external}<Icon name="external" class="bb-nav-ext size-3.5" />{/if}
								</a>
							</li>
						{/each}
					</ul>
				</div>
			{/each}
		</nav>
	</aside>

	<div class="bb-main" id="bb-content" bind:this={main} inert={drawerOpen}>
		{#if !hideTopbar}
			<header class="bb-topbar">
				<button
					type="button"
					class="btn btn-ghost btn-sm btn-square"
					bind:this={toggleButton}
					onclick={toggle}
					aria-label={collapsed ? m.nav_expand() : m.nav_collapse()}
					aria-expanded={mobile.current ? drawer : !collapsed}
					title={collapsed ? m.nav_expand() : m.nav_collapse()}
				>
					<Icon name="panel-left" class="size-[1.125rem]" />
				</button>
				{#if topStart}{@render topStart()}{/if}
				<div class="bb-topbar-end">
					{#if topEnd}{@render topEnd()}{/if}
				</div>
				{#if topProgress}{@render topProgress()}{/if}
			</header>
		{:else}
			<button
				type="button"
				class="bb-float btn btn-primary btn-circle"
				bind:this={toggleButton}
				onclick={toggle}
				aria-label={m.menu()}
				aria-expanded={mobile.current ? drawer : !collapsed}
			>
				<Icon name="panel-left" class="size-5" />
			</button>
		{/if}
		{@render children()}
	</div>
</div>

<style>
	.bb-shell {
		display: flex;
		flex: 1;
		min-height: 100dvh;
		min-width: 0;
	}
	.bb-skip {
		position: fixed;
		top: 0.25rem;
		left: 0.25rem;
		z-index: 100;
		padding: 0.375rem 0.75rem;
		border-radius: var(--radius-field);
		background: var(--color-primary);
		color: var(--color-primary-content);
		font-size: 0.8125rem;
		font-weight: 600;
		transform: translateY(-200%);
	}
	.bb-skip:focus-visible {
		transform: none;
	}
	.bb-rail {
		position: sticky;
		top: 0;
		z-index: 30;
		display: flex;
		flex-direction: column;
		flex: none;
		width: var(--bb-rail-w);
		height: 100dvh;
		background: var(--bb-rail);
		border-right: 1px solid var(--color-base-300);
		transition: width 200ms var(--bb-ease);
	}
	.bb-brand {
		display: flex;
		align-items: center;
		flex: none;
		height: var(--bb-topbar-h);
		padding-inline: 1rem;
		border-bottom: 1px solid var(--color-base-300);
	}
	.bb-brand a {
		display: flex;
		align-items: center;
	}
	.bb-logo-full {
		height: 1.75rem;
		width: auto;
	}
	.bb-logo-mark {
		display: none;
		height: 1.75rem;
		width: 1.75rem;
		object-fit: contain;
	}
	:global(:root[data-theme='dark']) .bb-brand img {
		filter: brightness(0) invert(1);
		opacity: 0.92;
	}
	.bb-rail-top {
		flex: none;
		padding: 0.5rem 0.5rem 0;
	}
	.bb-nav {
		flex: 1;
		overflow-y: auto;
		overscroll-behavior: contain;
		padding: 0.25rem 0.5rem 1rem;
	}
	.bb-nav-group {
		padding-top: 0.75rem;
	}
	.bb-nav-label {
		padding: 0 0.625rem 0.25rem;
		font-size: 0.75rem;
		font-weight: 500;
		color: var(--bb-subtle);
		white-space: nowrap;
	}
	.bb-nav ul {
		display: flex;
		flex-direction: column;
		gap: 1px;
	}
	.bb-nav-item {
		display: flex;
		align-items: center;
		gap: 0.625rem;
		height: 2rem;
		padding-inline: 0.625rem;
		border-radius: var(--radius-field);
		color: var(--bb-muted);
		font-size: 0.8125rem;
		white-space: nowrap;
		transition:
			background-color 150ms var(--bb-ease),
			color 150ms var(--bb-ease);
	}
	.bb-nav-item:hover {
		background: var(--bb-hover);
		color: var(--color-base-content);
	}
	.bb-nav-item.is-active {
		background: var(--bb-selected);
		color: var(--bb-link);
		font-weight: 600;
	}
	.bb-nav-icon {
		position: relative;
		display: flex;
		flex: none;
	}
	.bb-nav-text {
		flex: 1;
		min-width: 0;
		overflow: hidden;
		text-overflow: ellipsis;
	}
	.bb-nav-badge {
		flex: none;
		min-width: 1.25rem;
		padding: 0 0.3125rem;
		border-radius: 0.625rem;
		background: var(--color-warning);
		color: var(--color-warning-content);
		font-size: 0.6875rem;
		font-weight: 600;
		line-height: 1.25rem;
		text-align: center;
		font-variant-numeric: tabular-nums;
	}
	.bb-nav-dot {
		display: none;
		position: absolute;
		top: -2px;
		right: -3px;
		width: 0.4375rem;
		height: 0.4375rem;
		border-radius: 50%;
		background: var(--color-warning);
	}
	:global(.bb-nav-ext) {
		flex: none;
		color: var(--bb-subtle);
	}

	.bb-main {
		display: flex;
		flex-direction: column;
		flex: 1;
		min-width: 0;
		background: var(--bb-ground);
	}
	.bb-topbar {
		position: sticky;
		top: 0;
		z-index: 20;
		display: flex;
		align-items: center;
		gap: 0.5rem;
		flex: none;
		height: var(--bb-topbar-h);
		padding-inline: 0.75rem;
		background: var(--color-base-100);
		border-bottom: 1px solid var(--color-base-300);
	}
	.bb-topbar-end {
		display: flex;
		align-items: center;
		gap: 0.25rem;
		margin-left: auto;
		min-width: 0;
	}
	.bb-scrim {
		display: none;
	}
	.bb-float {
		position: fixed;
		left: 1rem;
		bottom: 1rem;
		z-index: 40;
	}

	/* 桌面端折叠为图标栏 */
	@media (min-width: 768px) {
		.is-collapsed .bb-rail {
			width: var(--bb-rail-w-collapsed);
		}
		.is-collapsed .bb-brand {
			justify-content: center;
			padding-inline: 0;
		}
		.is-collapsed .bb-logo-full {
			display: none;
		}
		.is-collapsed .bb-logo-mark {
			display: block;
		}
		.is-collapsed .bb-nav-label {
			height: 1px;
			padding: 0;
			margin: 0 0.5rem 0.375rem;
			overflow: hidden;
			background: var(--color-base-300);
			color: transparent;
		}
		.is-collapsed .bb-nav-item {
			justify-content: center;
			padding-inline: 0;
		}
		.is-collapsed .bb-nav-text,
		.is-collapsed .bb-nav-badge,
		.is-collapsed :global(.bb-nav-ext) {
			display: none;
		}
		.is-collapsed .bb-nav-dot {
			display: block;
		}
	}

	/* 手机端：侧栏变为抽屉 */
	@media (max-width: 767px) {
		.bb-rail {
			position: fixed;
			inset-block: 0;
			left: 0;
			width: min(17rem, 84vw);
			transform: translateX(-100%);
			/* 收起的抽屉不进 Tab 序列 */
			visibility: hidden;
			transition:
				transform 220ms var(--bb-ease),
				visibility 0s 220ms;
		}
		.is-drawer .bb-rail {
			transform: none;
			visibility: visible;
			transition: transform 220ms var(--bb-ease);
		}
		.is-drawer .bb-scrim {
			display: block;
			position: fixed;
			inset: 0;
			z-index: 25;
			background: rgb(0 0 0 / 0.45);
		}
		.bb-nav-item {
			height: 2.5rem;
			font-size: 0.875rem;
		}
		.bb-topbar {
			padding-inline: 0.5rem;
			gap: 0.25rem;
		}
	}
</style>
