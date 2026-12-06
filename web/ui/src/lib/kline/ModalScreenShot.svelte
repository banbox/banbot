<script lang="ts">
  import Modal from "./Modal.svelte"
  import * as m from '$lib/paraglide/messages.js'
  
  let { show = $bindable(), url = $bindable() } = $props();

  function handleConfirm(from: string) {
    if (from === 'download') {
      const a = document.createElement('a');
      a.download = 'screenshot';
      a.href = url;
      document.body.appendChild(a);
      a.click();
      a.remove();
    }
    show = false;
  }
</script>

<Modal title={m.screenshot()} width={640} bind:show={show} click={handleConfirm} buttons={['download', 'cancel']}>
  <img src={url} alt={m.screenshot()} class="block w-full rounded border border-base-300" />
</Modal>
