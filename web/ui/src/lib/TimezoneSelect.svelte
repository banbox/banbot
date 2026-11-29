<script lang="ts">
  import { onMount } from 'svelte';
  import { getTimezoneSelectOptions } from '$lib/dateutil';
  import { setTimezone, timezonePreference } from '$lib/stores/timezone';
  import * as m from '$lib/paraglide/messages';

  let { class: className = '', onChange }: { class?: string; onChange?: () => void } = $props();
  const presets = getTimezoneSelectOptions();
  const presetKeys = new Set<string>(presets.map(({ key }) => key));
  let supported = $state<string[]>([]);
  let additionalZones = $derived(
    [...new Set([...supported, $timezonePreference])]
      .filter((zone) => !presetKeys.has(zone))
      .sort()
  );

  onMount(() => {
    supported = Intl.supportedValuesOf?.('timeZone') ?? [];
  });
</script>

<select class="select {className}" aria-label={m.timezone()} value={$timezonePreference}
  onchange={(event) => {
    setTimezone(event.currentTarget.value);
    onChange?.();
  }}>
  {#each presets as { key, text } (key)}
    <option value={key}>{m[text]().replace(/^\(UTC[+-][^)]*\)\s*/, '')}</option>
  {/each}
  {#each additionalZones as zone (zone)}
    <option value={zone}>{zone}</option>
  {/each}
</select>
