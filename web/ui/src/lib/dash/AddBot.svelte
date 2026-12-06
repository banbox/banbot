<script lang="ts">
  import type { BotTicket } from '$lib/dash/types';
  import ConnectBot from '$lib/dash/ConnectBot.svelte';

  // 保持原有接口：/dash 列表页与仪表盘外壳都通过它接入机器人
  let { newBot }: { newBot: (m: BotTicket) => void } = $props();
</script>

<ConnectBot {newBot} />
