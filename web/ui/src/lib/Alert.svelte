<script lang="ts">
	import * as m from '$lib/paraglide/messages.js';
	const icons = {
		info: 'M13 16h-1v-4h-1m1-4h.01M21 12a9 9 0 11-18 0 9 9 0 0118 0z',
		success: 'M9 12l2 2 4-4m6 2a9 9 0 11-18 0 9 9 0 0118 0z',
		warning:
			'M12 9v2m0 4h.01m-6.938 4h13.856c1.54 0 2.502-1.667 1.732-3L13.732 4c-.77-1.333-2.694-1.333-3.464 0L3.34 16c-.77 1.333.192 3 1.732 3z',
		error: 'M10 14l2-2m0 0l2-2m-2 2l-2-2m2 2l2 2m7-2a9 9 0 11-18 0 9 9 0 0118 0z'
	};

	/**
	 * 单条 toast。堆叠、定位由全局 .bb-toasts 容器负责（routes/+layout.svelte 渲染一次），
	 * 这里只画一条：可关闭（onclose）、悬停/聚焦暂停计时（onpause/onresume）、重复计数（count）。
	 */
	interface AlertProps {
		type: 'info' | 'success' | 'warning' | 'error';
		text: string;
		count?: number;
		onclose?: () => void;
		onpause?: () => void;
		onresume?: () => void;
	}

	let { type = 'info', text = '', count = 1, onclose, onpause, onresume }: AlertProps = $props();
</script>

<div
	role={type === 'error' || type === 'warning' ? 'alert' : 'status'}
	class="bb-toast bb-toast-{type}"
	onmouseenter={onpause}
	onmouseleave={onresume}
	onfocusin={onpause}
	onfocusout={onresume}
>
	<svg
		xmlns="http://www.w3.org/2000/svg"
		class="bb-toast-icon"
		fill="none"
		viewBox="0 0 24 24"
		aria-hidden="true"
	>
		<path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d={icons[type]} />
	</svg>
	<pre>{text}</pre>
	{#if count > 1}<span class="bb-toast-count num">×{count}</span>{/if}
	{#if onclose}
		<button type="button" class="bb-toast-close" aria-label={m.close()} onclick={onclose}>
			<svg
				viewBox="0 0 24 24"
				fill="none"
				stroke="currentColor"
				stroke-width="2"
				aria-hidden="true"
			>
				<path stroke-linecap="round" stroke-linejoin="round" d="M6 18 18 6M6 6l12 12" />
			</svg>
		</button>
	{/if}
</div>

<style>
	.bb-toast {
		position: relative;
		display: flex;
		align-items: flex-start;
		gap: 0.5rem;
		flex: none;
		width: max-content;
		max-width: 100%;
		padding: 0.625rem 0.875rem;
		border: 1px solid var(--color-base-300);
		border-radius: var(--radius-box);
		background: var(--color-base-100);
		color: var(--color-base-content);
		box-shadow: var(--bb-shadow-modal);
		pointer-events: auto;
		animation: bb-toast-in 200ms var(--bb-ease);
	}
	.bb-toast-icon {
		flex: none;
		width: 1.125rem;
		height: 1.125rem;
		margin-top: 0.0625rem;
		stroke: currentColor;
	}
	.bb-toast-info .bb-toast-icon {
		color: var(--color-info);
	}
	.bb-toast-success .bb-toast-icon {
		color: var(--bb-up);
	}
	.bb-toast-warning .bb-toast-icon {
		color: var(--color-warning);
	}
	.bb-toast-error .bb-toast-icon {
		color: var(--bb-down);
	}
	.bb-toast-error {
		border-color: color-mix(in oklab, var(--bb-down) 45%, var(--color-base-300));
	}
	pre {
		min-width: 0;
		font-family: inherit;
		max-height: 12rem;
		overflow: auto;
		font-size: var(--text-label);
		line-height: 1.45;
		white-space: pre-wrap;
		overflow-wrap: anywhere;
	}
	.bb-toast-count {
		flex: none;
		color: var(--bb-subtle);
		font-size: var(--text-caption);
	}
	.bb-toast-close {
		flex: none;
		display: inline-grid;
		place-items: center;
		width: 1.5rem;
		height: 1.5rem;
		margin: -0.25rem -0.5rem -0.25rem 0;
		border-radius: var(--radius-field);
		color: var(--bb-muted);
	}
	.bb-toast-close:hover {
		background: var(--bb-hover);
		color: var(--color-base-content);
	}
	.bb-toast-close svg {
		width: 0.875rem;
		height: 0.875rem;
	}
	@keyframes bb-toast-in {
		from {
			opacity: 0;
			transform: translateY(-0.375rem);
		}
		to {
			opacity: 1;
			transform: translateY(0);
		}
	}
</style>
