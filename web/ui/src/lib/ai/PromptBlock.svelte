<script lang="ts">
	import Icon from '$lib/Icon.svelte';
	import * as m from '$lib/paraglide/messages.js';
	import { formatCountdown, remainingSeconds, type CodeResult } from './connect';

	let {
		result,
		now,
		busy = false,
		onregenerate
	}: {
		result: CodeResult;
		now: number;
		busy?: boolean;
		onregenerate: () => void;
	} = $props();

	let feedback = $state<'' | 'copied' | 'failed'>('');
	let text = $state<HTMLElement>();
	const left = $derived(remainingSeconds(result.expiresAt, now));
	const expired = $derived(left <= 0);
	// 新的连接码到来时清掉上一次的复制反馈
	$effect(() => {
		void result.code;
		feedback = '';
	});

	async function copy() {
		if (expired) return;
		try {
			await navigator.clipboard.writeText(result.prompt);
			feedback = 'copied';
		} catch {
			// 剪贴板不可用（非安全上下文等）：选中文字，让用户手动复制
			if (text) {
				const range = document.createRange();
				range.selectNodeContents(text);
				const sel = getSelection();
				sel?.removeAllRanges();
				sel?.addRange(range);
			}
			feedback = 'failed';
		}
	}
</script>

<div class="space-y-2">
	<p
		bind:this={text}
		id="ai-prompt-text"
		class="prompt"
		class:is-expired={expired}
		tabindex="0"
		aria-label={m.ai_prompt_label()}
	>
		{result.prompt}
	</p>
	<div class="flex flex-wrap items-center gap-x-3 gap-y-2">
		{#if expired}
			<button type="button" class="btn btn-primary btn-sm" disabled={busy} onclick={onregenerate}>
				{#if busy}<span class="loading loading-spinner loading-xs" aria-hidden="true"
					></span>{:else}<Icon name="refresh" class="size-4" />{/if}
				{m.ai_regenerate()}
			</button>
		{:else}
			<button
				type="button"
				id="ai-copy"
				class="btn btn-primary btn-sm"
				onclick={copy}
				aria-describedby="ai-copy-status"
			>
				<Icon
					name={feedback === 'copied' ? 'check' : 'doc-copy'}
					class="size-4"
				/>{m.ai_copy_prompt()}
			</button>
		{/if}
		<p
			id="ai-copy-status"
			role="status"
			class="min-h-5 text-[0.8125rem] {feedback === 'failed'
				? 'text-error'
				: feedback === 'copied'
					? 'text-base-content font-medium'
					: 'bb-muted'}"
		>
			{#if expired}{m.ai_expired()}{:else if feedback === 'copied'}{m.ai_copied()}{:else if feedback === 'failed'}{m.ai_copy_failed()}{/if}
		</p>
		{#if !expired}
			<p class="num text-[0.8125rem] bb-muted">
				{m.ai_valid_for({ time: formatCountdown(left) })}
			</p>
		{/if}
	</div>
	{#if result.serverName}
		<p class="text-[0.8125rem] bb-muted">{m.ai_server_name({ name: result.serverName })}</p>
	{/if}
</div>

<style>
	.prompt {
		padding: 0.875rem 1rem;
		border: 1px solid var(--color-primary);
		border-radius: var(--radius-box);
		background: var(--bb-selected);
		font-size: 0.9375rem;
		line-height: 1.6;
		overflow-wrap: anywhere;
		white-space: pre-wrap;
		max-height: 12rem;
		overflow: auto;
		user-select: all;
		cursor: text;
		transition:
			opacity 150ms var(--bb-ease),
			border-color 150ms var(--bb-ease);
	}
	.prompt:focus-visible {
		outline: 2px solid var(--color-primary);
		outline-offset: 2px;
	}
	.prompt.is-expired {
		opacity: 0.55;
		border-color: var(--color-base-300);
		background: var(--color-base-200);
		user-select: none;
	}
	.num {
		font-variant-numeric: tabular-nums;
	}
</style>
