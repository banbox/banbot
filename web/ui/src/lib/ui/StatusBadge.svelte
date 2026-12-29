<script lang="ts">
	/**
	 * 状态标签：后端原值 -> 本地化文案 + 颜色，始终带文字（不只靠颜色）。
	 *   <StatusBadge status={job.status} />                  running/pending/ok/error/done/idle/warn/canceled 及常见别名
	 *   <StatusBadge status="error" label={m.xxx()} dot />   自定义文案、前置圆点
	 * 无法识别的原值按原文显示为中性标签。
	 */
	import * as m from '$lib/paraglide/messages.js';
	import { normalizeStatus, type StatusKey } from './status';

	interface Props {
		status: string | null | undefined;
		/** 覆盖默认文案 */
		label?: string;
		dot?: boolean;
		size?: 'xs' | 'sm';
		class?: string;
	}
	let { status, label, dot = false, size = 'sm', class: classes = '' }: Props = $props();

	const key = $derived(normalizeStatus(status));
	const labels: Record<StatusKey, () => string> = {
		ok: () => m.ui_status_ok(),
		running: () => m.ui_status_running(),
		pending: () => m.ui_status_pending(),
		warn: () => m.ui_status_warn(),
		error: () => m.ui_status_error(),
		idle: () => m.ui_status_idle(),
		done: () => m.ui_status_done(),
		canceled: () => m.ui_status_canceled()
	};
	const tones: Record<StatusKey, string> = {
		ok: 'badge-success',
		running: 'badge-info',
		pending: 'badge-warning',
		warn: 'badge-warning',
		error: 'badge-error',
		idle: 'badge-ghost',
		done: 'badge-success',
		canceled: 'badge-ghost'
	};
	const text = $derived(
		label ?? (key ? labels[key]() : status ? String(status) : m.ui_status_unknown())
	);
	const tone = $derived(key ? tones[key] : 'badge-ghost');
</script>

<span class="badge badge-soft badge-{size} {tone} gap-1 whitespace-nowrap {classes}">
	{#if dot}<span class="bb-status-dot" class:is-live={key === 'running'}></span>{/if}
	{text}
</span>

<style>
	.bb-status-dot {
		width: 0.375rem;
		height: 0.375rem;
		border-radius: 50%;
		background: currentColor;
	}
	.bb-status-dot.is-live {
		animation: bb-status-pulse 1.6s ease-in-out infinite;
	}
	@keyframes bb-status-pulse {
		50% {
			opacity: 0.35;
		}
	}
</style>
