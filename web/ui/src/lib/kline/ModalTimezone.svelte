<script lang="ts">
  import Modal from "./Modal.svelte"
  import PickList from "./PickList.svelte"
  import Icon from '$lib/Icon.svelte';
  import { onMount } from 'svelte';
  import * as m from '$lib/paraglide/messages.js'
  import { getTimezoneSelectOptions } from '$lib/dateutil';
  import { BROWSER_TIMEZONE, setTimezone, timezonePreference } from '$lib/stores/timezone';

  let { show = $bindable() } = $props();

  type Zone = { key: string; label: string; zone: string };
  // 与 TimezoneSelect 相同的来源与文案：预设时区在前，其余为浏览器支持的 IANA 时区
  const presets: Zone[] = getTimezoneSelectOptions().map(({ key, text }) => ({
    key,
    label: m[text]().replace(/^\(UTC[+-][^)]*\)\s*/, ''),
    zone: key === BROWSER_TIMEZONE ? '' : key
  }));
  const presetKeys = new Set(presets.map(({ key }) => key));
  let supported = $state<string[]>([]);
  const zones = $derived([
    ...presets,
    ...[...new Set([...supported, $timezonePreference])]
      .filter((zone) => !presetKeys.has(zone))
      .sort()
      .map((zone) => ({ key: zone, label: zone, zone: '' }))
  ]);

  onMount(() => {
    supported = Intl.supportedValuesOf?.('timeZone') ?? [];
  });

  function choose(zone: Zone) {
    setTimezone(zone.key);
    show = false;
  }
</script>

<Modal title={m.timezone()} width={420} bind:show={show} buttons={[]}>
  <PickList items={zones} key={(zone) => zone.key} pick={choose} placeholder={m.kline_search_timezone()}
    filter={(zone, keyword) => zone.label.toLowerCase().includes(keyword) || zone.key.toLowerCase().includes(keyword)}
    selected={(zone) => zone.key === $timezonePreference} limit={600}>
    {#snippet row(zone)}
      <span class="min-w-0 flex-1 truncate" class:font-semibold={zone.key === $timezonePreference}>{zone.label}</span>
      {#if zone.key === $timezonePreference}<Icon name="check" class="size-4 shrink-0 text-primary" />{/if}
      {#if zone.zone}<span class="shrink-0 text-xs bb-subtle">{zone.zone}</span>{/if}
    {/snippet}
  </PickList>
</Modal>
