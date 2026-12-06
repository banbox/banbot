<script lang="ts">
  let {
    label,
    value=$bindable(''),
    editable = false,
  }: {
    label: string;
    value: any;
    editable?: boolean;
  } = $props();

</script>

{#if editable}
  <label class="flex flex-col gap-1 text-sm">
    <span class="bb-muted">{label}</span>
    <input type="text" class="input input-sm w-full" bind:value={value}/>
  </label>
{:else}
  <dl class="bb-dl">
    <dt>{label}</dt>
    <dd>{value}</dd>
  </dl>
{/if}
