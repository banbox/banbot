<script lang="ts">
  import { onDestroy, onMount } from 'svelte';
  import * as m from '$lib/paraglide/messages.js';
  import Icon from '$lib/Icon.svelte';
  import { retryRemaining } from '$lib/dash/connect';
  import { fetchChallenge } from '$lib/dash/connect-net';
  import { encodePowToken, localExpiry, startSolve, type PowPhase, type PowSolver } from '$lib/dash/pow';

  interface Props {
    /** 机器人地址（不带尾斜杠） */
    base: string;
    /** 验证通过后的一次性 token；求解中、过期或被重置时为空串 */
    token?: string;
    /** 阶段变化时通知父组件 */
    onstate?: (phase: PowPhase) => void;
  }
  let { base, token = $bindable(''), onstate }: Props = $props();

  const DEFAULT_WAIT_SECONDS = 10;

  let phase = $state<PowPhase>('fetching');
  let progress = $state(0);
  let waitUntil = $state(0);
  let now = $state(Date.now());
  const remaining = $derived(retryRemaining(waitUntil, now));

  let run = 0;
  let solver: PowSolver | undefined;
  let expireTimer: ReturnType<typeof setTimeout> | undefined;

  function setPhase(next: PowPhase) {
    phase = next;
    onstate?.(next);
  }

  function stop() {
    solver?.cancel();
    solver = undefined;
    clearTimeout(expireTimer);
  }

  async function start() {
    const id = ++run;
    stop();
    token = '';
    progress = 0;
    waitUntil = 0;
    setPhase('fetching');
    const rsp = await fetchChallenge(base);
    if (id !== run) return;
    if (!rsp.ok) {
      if (rsp.kind === 'limited') {
        waitUntil = Date.now() + (rsp.retryAfter ?? DEFAULT_WAIT_SECONDS) * 1000;
        now = Date.now();
        setPhase('limited');
      } else {
        setPhase('failed');
      }
      return;
    }
    const ch = rsp.challenge;
    const expireAt = localExpiry(ch.salt, Date.now());
    setPhase('solving');
    const mine = startSolve(ch, (done) => {
      if (id === run) progress = Math.min(1, done / (ch.maxnumber + 1));
    });
    solver = mine;
    let n: number | null | undefined;
    try {
      n = await mine.done;
    } catch {
      n = null;
    }
    if (id !== run || n === undefined) return;
    if (n === null) {
      setPhase('failed');
      return;
    }
    progress = 1;
    token = encodePowToken(ch, n);
    setPhase('ready');
    // 过期前自动作废并重新出题；求解太慢已过期时立即重来
    expireTimer = setTimeout(() => void start(), Math.max(0, expireAt - Date.now()));
  }

  /** 解只能用一次：登录失败（或任何一次提交）后由父组件调用，丢弃旧 token 并重新出题 */
  export function reset() {
    void start();
  }

  // 429 倒计时，结束后自动重试
  $effect(() => {
    if (phase !== 'limited' || !waitUntil) return;
    now = Date.now();
    const timer = window.setInterval(() => {
      now = Date.now();
      if (retryRemaining(waitUntil, now) <= 0) {
        window.clearInterval(timer);
        void start();
      }
    }, 500);
    return () => window.clearInterval(timer);
  });

  onMount(() => void start());
  onDestroy(() => {
    run++;
    stop();
  });

  const pct = $derived(Math.round(progress * 100));
</script>

<div class="flex flex-col gap-1.5 text-sm">
  <span class="bb-muted">{m.pw_label()}</span>
  <div role="status" aria-live="polite" class="flex min-h-9 items-center gap-2.5 rounded border border-base-300 bg-base-200 px-2.5 py-1.5 text-[0.8125rem]">
    {#if phase === 'ready'}
      <Icon name="check-circle" class="size-4 shrink-0 text-success" />
      <span>{m.pw_verified()}</span>
    {:else if phase === 'failed'}
      <Icon name="alert" class="size-4 shrink-0 text-error" />
      <span class="text-error min-w-0 flex-1">{m.pw_failed()}</span>
      <button type="button" class="btn btn-xs" onclick={() => void start()}>{m.pw_retry()}</button>
    {:else if phase === 'limited'}
      <Icon name="clock" class="size-4 shrink-0 text-warning" />
      <span class="min-w-0 flex-1">{remaining > 0 ? m.pw_limited_in({ n: remaining }) : m.pw_limited()}</span>
    {:else}
      <span class="shrink-0">{m.pw_verifying()}</span>
      {#if phase === 'solving'}
        <progress class="progress progress-primary h-1.5 min-w-0 flex-1" value={pct} max="100" aria-label={m.pw_progress()}></progress>
        <span class="num bb-muted w-9 shrink-0 text-right">{pct}%</span>
      {:else}
        <progress class="progress progress-primary h-1.5 min-w-0 flex-1" aria-label={m.pw_progress()}></progress>
      {/if}
    {/if}
  </div>
</div>
