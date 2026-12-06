<script lang="ts">
  import Chart from "$lib/kline/Chart.svelte";
  import { writable } from "svelte/store";
  import { persisted } from "svelte-persisted-store";
  import { ChartCtx, ChartSave } from "$lib/kline/chart";
  import {site} from '$lib/stores/site';
  import {dev} from '$app/env';
  import {derived} from 'svelte/store';
  
  site.update((s) => {
    if(dev){
      s.apiHost = 'http://localhost:8000';
    }
    s.apiReady = true;
    return s;
  });

  const kcCtx = writable<ChartCtx>(new ChartCtx());
  let saveRaw = new ChartSave();
  saveRaw.key = 'chart';
  const kcSave = persisted(saveRaw.key, saveRaw);
  let kc: Chart;

  
  const klineLoad = derived(kcCtx, ($ctx) => $ctx.initDone);
  klineLoad.subscribe(val => {
    $kcCtx.fireOhlcv += 1;
  })
</script>

<!-- 独立 K 线页：没有外壳，图表工作区铺满整个视口 -->
<div class="flex h-dvh min-h-80 flex-col bg-base-100">
  <Chart bind:this={kc} ctx={kcCtx} save={kcSave} customLoad={true} homeLink={true} />
</div>
