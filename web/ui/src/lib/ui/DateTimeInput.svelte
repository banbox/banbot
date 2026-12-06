<script lang="ts">
  import type { HTMLInputAttributes } from 'svelte/elements';
  import * as m from '$lib/paraglide/messages.js';
  import { formatInstant, parseInputTime } from '$lib/dateutil';
  import { displayTimezone } from '$lib/stores/timezone';

  /**
   * 统一的 UTC/24 小时时间输入：文本框显示并接受 `YYYY-MM-DD HH:mm`（可选 `:ss`），也接受粘贴 ISO 字符串。
   * 对外的 value 与原生 datetime-local 相同：显示时区下的 `YYYY-MM-DDTHH:mm`（有秒时 `:ss`），空串为未填。
   * 输入非法时只显示错误态，不改 value、不清空输入。
   */
  interface Props extends Omit<HTMLInputAttributes, 'value' | 'type' | 'step'> {
    value?: string;
    /** 与 datetime-local 一致：step 小于 60 时占位提示带秒 */
    step?: number | string;
  }
  let { value = $bindable(''), step, class: className = '', placeholder, title, ...rest }: Props = $props();

  const WALL = /^(\d{4})-(\d{2})-(\d{2})(?:[T ](\d{2}):(\d{2})(?::(\d{2}))?)?$/;
  const ABSOLUTE = /^(?:-?\d{10}|-?\d{13}|\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2}))$/i;

  const show = (v: string) => v.replace('T', ' ');
  let text = $state(show(value));
  let invalid = $state(false);
  let emitted = value;

  // 外部改写 value（含重置）时同步文本；自己发出的值不回写，避免打断输入
  $effect(() => {
    if (value !== emitted) {
      emitted = value;
      text = show(value);
      invalid = false;
    }
  });

  /** 返回规范化后的 value；非法返回 undefined */
  function normalize(raw: string, zone: string): string | undefined {
    raw = raw.trim();
    if (!raw) return '';
    const wall = WALL.exec(raw);
    if (wall) {
      const [, y, mo, d, h = '00', mi = '00', s] = wall;
      // 只校验日历与钟点；夏令时跳变等歧义时刻交给调用方的 parseInputTime 报错
      const check = new Date(Date.UTC(+y, +mo - 1, +d, +h, +mi, +(s ?? 0)));
      if (check.getUTCMonth() !== +mo - 1 || check.getUTCDate() !== +d || +h > 23 || +mi > 59 || +(s ?? 0) > 59) return undefined;
      return `${y}-${mo}-${d}T${h}:${mi}${s ? ':' + s : ''}`;
    }
    if (ABSOLUTE.test(raw)) {
      const ms = parseInputTime(raw, zone);
      if (!Number.isFinite(ms)) return undefined;
      const full = formatInstant(ms, 'YYYY-MM-DDTHH:mm:ss', zone);
      return full.endsWith(':00') ? full.slice(0, -3) : full;
    }
    return undefined;
  }

  function onInput(event: Event) {
    text = (event.currentTarget as HTMLInputElement).value;
    const next = normalize(text, $displayTimezone);
    invalid = next === undefined;
    if (next !== undefined && next !== value) {
      emitted = next;
      value = next;
    }
  }

  function onBlur() {
    // 有效输入在失焦时整理成统一写法；非法输入保持原样等待修改
    if (!invalid) text = show(value);
  }

  const hint = $derived(invalid ? m.rv_datetime_invalid() : title);
  const holder = $derived(placeholder ?? (step !== undefined && Number(step) < 60 ? 'YYYY-MM-DD HH:mm:ss' : 'YYYY-MM-DD HH:mm'));
</script>

<input {...rest} type="text" inputmode="numeric" autocomplete="off" spellcheck="false"
  class="input tabular-nums {className}" class:input-error={invalid}
  placeholder={holder} value={text} title={hint} aria-invalid={invalid ? 'true' : undefined}
  oninput={onInput} onblur={onBlur} />
