<script lang="ts">
  import { acc } from '$lib/dash/store';
  import { configAccountIdentity } from './config-edit';
  import Settings from './Settings.svelte';
</script>

{#if $acc.account && $acc.token}
  {#key configAccountIdentity($acc)}
    <Settings />
  {/key}
{/if}
