<script lang="ts">
  import Modal from "./Modal.svelte"
  import * as m from '$lib/paraglide/messages.js'
  import TimezoneSelect from '$lib/TimezoneSelect.svelte';

  let { show = $bindable() } = $props();

  function handleConfirm(from: string) {
    show = false;
  }
</script>

<Modal title={m.timezone()} width={400} bind:show={show} click={handleConfirm}>
  <div class="flex justify-center items-center min-h-[70px]">
    <TimezoneSelect class="w-[70%]" />
  </div>
</Modal> 