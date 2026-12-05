<script lang="ts">
  import {page} from '$app/state';
  import {onMount, setContext} from 'svelte';
  import * as kc from 'klinecharts';
  import {type Nullable} from 'klinecharts';
  import {persisted} from 'svelte-persisted-store';
  import {ChartCtx, ChartSave} from './chart';
  import overlays from './overlays';
  import figures from './figures';
  import indicators from './indicators';
  import MyDatafeed from './mydatafeed';
  import {adjustFromTo, fmtDateStr, getUTCStamp, makeFormatDate, TFToSecs, parseInputTime} from '../dateutil';
  import type {BarArr, Period, SymbolInfo} from './types';
  import DrawBar from './DrawBar.svelte';
  import {getApi} from '../netio';
  import {makeCloudInds} from './indicators/cloudInds';
  import {browser} from '$app/env';
  import {build_ohlcvs, GetNumberDotOffset, getThemeStyles} from './coms';
  import {createAlertStore} from '../stores/alerts';
  import Alert from '../Alert.svelte';
  import type {Writable} from 'svelte/store';
  import {derived, writable} from 'svelte/store';
  import MenuBar from './MenuBar.svelte';
  import _ from 'lodash';

  import { displayTimezone } from '$lib/stores/timezone';
  import * as m from '$lib/paraglide/messages';

  const datafeed = new MyDatafeed()
  overlays.forEach(o => kc.registerOverlay(o))
  figures.forEach(f => kc.registerFigure(f))
  indicators.forEach((o: any) => {
    if(o.extendData == 'datafeed'){
      o.extendData = datafeed
    }
    kc.registerIndicator(o)
  })

  let {
    ctx = writable<ChartCtx>(new ChartCtx()),
    save = persisted('chart', new ChartSave()),
    class: className = '',
    customLoad=false,
  }: {
    ctx: Writable<ChartCtx>,
    save: Writable<ChartSave>,
    class?: string,
    customLoad?: boolean
  } = $props()

  const maxBarNum = 5000;
  if($save.key){
    $save.key = 'chart'
  }

  let chartRef: HTMLElement
  let drawBarRef = $state<DrawBar>()
  const chart: Writable<Nullable<kc.Chart>> = writable(null)
  const batchNum = 500;
  const alerts = createAlertStore();
  let loadBump = $state(0);
  
  setContext('ctx', ctx)
  setContext('save', save)
  setContext('chart', chart)
  setContext('alerts', alerts)
  setContext('datafeed', datafeed)
  
  async function loadCloudInds() {
    const rsp = await getApi('/kline/all_inds')
    if (rsp.code != 200) {
      console.error('load cloud inds net error', rsp)
    } else {
      const oldIndMap = $ctx.allInds.reduce((data, v) => {
        data[v.name] = true;
        return data;
      }, {} as Record<string, boolean>);
      const ind_arr = rsp.data as any[]
      ind_arr.map((v: any) => {
        return {cloud: true, ...v}
      }).forEach((v: any) => {
        if (!oldIndMap[v.name]) {
          $ctx.allInds.push(v)
        }
      })
      makeCloudInds(ind_arr).forEach((o: any) => {
        kc.registerIndicator(o)
      })
      $ctx.cloudIndLoaded += 1
    }
  }
  if (browser) {
    loadCloudInds()
  }

  onMount(() => {
    const element = chartRef
    chart.set(kc.init(element, {
      timezone: $displayTimezone,
      customApi: {
        formatDate: makeFormatDate($save.period.timespan, $displayTimezone)
      }
    }))
    const resize = () => {
      $chart?.resize()
    }
    window.addEventListener('resize', resize)
    let chartObj = $chart!;
    chartObj.setLoadMoreDataCallback(({type, data, callback}) => {
      if($ctx.loadingKLine)return;
      const request = historyRequest;
      $ctx.loadingKLine = true
      let from = 0, to = 0;
      if (!!data){
        if (type === 'forward'){
          to = data.timestamp
          from = adjustFromTo($save.period, to, batchNum)[0]
        }
        else{
          from = data.timestamp + $save.period.secs * 1000
          to = getUTCStamp()
        }
      }
      const strategy = page.url.searchParams.get('strategy');
      datafeed.getHistoryKLineData({
        symbol: $save.symbol, 
        period: $save.period, 
        from, 
        to, 
        strategy
      }).then((res) => {
        if (request !== historyRequest) return;
        callback(res.data, res.data.length >= batchNum)
        $ctx.klineLoaded += 1;
        if (res.lays && res.lays.length > 0){
          res.lays.forEach(o => {
            drawBarRef?.addOverlay(o);
          });
        }
      }).finally(() => {
        if (request === historyRequest) $ctx.loadingKLine = false;
      });
    })
    const styles = getThemeStyles($save.theme)
    _.merge(styles, $state.snapshot($save.styles))
    chartObj.setStyles(styles)
    $ctx.initDone += 1
    if (!customLoad){
      loadSymbolPeriod()
    }
    loadSymbols();
    return () => {
      historyRequest++
      datafeed.unsubscribe()
      stopPeriod()
      stopSymbol()
      stopTheme()
      stopOhlcv()
      stopResize()
      clearTimeout(loadBumpTimer)
      window.removeEventListener('resize', resize)
      kc.dispose(element)
    }
  })

  async function loadSymbols(){
    if($ctx.loadingPairs || $save.allSymbols.length > 0)return;
    $ctx.loadingPairs = true;
    const symbols = await datafeed.getSymbols();
    $save.allSymbols = symbols;
    const exgs = new Set<string>();
    symbols.forEach(s => {
      if (s.exchange){
        exgs.add(s.exchange)
      }
    })
    save.update(s => {
      exgs.forEach(e => {
        s.allExgs.add(e)
      })
      return s
    })
    $ctx.loadingPairs = false;
  }
  
  async function loadKlineRange(symbol: SymbolInfo, period: Period, start_ms: number, stop_ms: number,
                              loadMore: boolean = true) {
    const chartObj = $chart;
    if (!chartObj) return
    const request = ++historyRequest
    datafeed.unsubscribe()
    $ctx.loadingKLine = true
    const strategy = page.url.searchParams.get('strategy');
    console.debug('loadKlineRange', {symbol, period, start_ms, stop_ms, strategy})
    const kdata = await datafeed.getHistoryKLineData({
      symbol, period, from: start_ms, to: stop_ms, strategy
    })
    if (request !== historyRequest) return
    const klines = kdata.data
    if (klines.length > 0) {
      const pricePrec = GetNumberDotOffset(Math.min(klines[0].low, klines[klines.length - 1].low)) + 3
      chartObj.setPrecision({price: pricePrec, volume: 0})
    }
    const hasMore = loadMore && klines.length > 0;
    chartObj.applyNewData(klines, hasMore)
    if(kdata.lays && kdata.lays.length > 0 && !!drawBarRef){
      kdata.lays.forEach(o => {
        drawBarRef!.addOverlay(o)
      })
    }
    $ctx.loadingKLine = false
    // 触发K线加载完毕事件
    $ctx.klineLoaded += 1
    if (klines.length) {
      const tf_msecs = TFToSecs(period.timeframe) * 1000
      const curTime = new Date().getTime()
      const stop_ms = klines[klines.length - 1].timestamp + tf_msecs
      if (stop_ms + tf_msecs > curTime) {
        // 加载的是最新的bar，则自动开启websocket监听
        datafeed.subscribe(symbol, result => {
          const kline = chartObj.getDataList()
          const last = kline[kline.length - 1]
          const lastBar: BarArr | null = last && last.timestamp ? [
            last.timestamp, last.open, last.high, last.low, last.close, last.volume ?? 0
          ] : null
          const ohlcvArr = build_ohlcvs(result.bars, result.secs * 1000, tf_msecs, lastBar)
          const store = (chartObj as any).getChartStore()
          store.addData(ohlcvArr, 'backward', {forward: true, backward:false})
        })
      }
    }
  }

  async function customLoadKline(){
    const start_ms = parseInputTime($save.dateStart)
    let stop_ms = parseInputTime($save.dateEnd)
    if(!start_ms || !stop_ms || start_ms >= stop_ms){
      alerts.error(m.invalid_input_time())
      return;
    }
    const tf_msecs = TFToSecs($save.period.timeframe) * 1000
    const totalNum = (stop_ms - start_ms) / tf_msecs;
    if(totalNum > maxBarNum){
      stop_ms = start_ms + tf_msecs * maxBarNum;
      const stop_str = fmtDateStr(stop_ms, undefined, $displayTimezone)
      alerts.warning(`too long:${totalNum}, cut ${maxBarNum} to ${stop_str}`)
    }
    await loadKlineRange($save.symbol, $save.period, start_ms, stop_ms, false)
  }

  function loadSymbolPeriod(){
    const s = $save.symbol
    const p = $save.period
    const curTime = new Date().getTime()
    const [from, to] = adjustFromTo(p, curTime, batchNum)
    loadKlineRange(s, p, from, curTime, !customLoad)
  }

  let loadBumpTimer: ReturnType<typeof setTimeout>
  function fireLoadBump(){
    if($ctx.clickSymbolPeriod > $ctx.lastSymbolPeriod){
      clearTimeout(loadBumpTimer);
      loadBumpTimer = setTimeout(() => {loadBump += 1;}, 500);
      $ctx.lastSymbolPeriod = $ctx.clickSymbolPeriod;
    }
  }

  // 监听周期变化
  const period = derived(save, ($save) => $save.period.timeframe);
  const stopPeriod = period.subscribe(() => {
    if ($ctx.loadingKLine) return
    if(customLoad){
      fireLoadBump();
      return;
    }
    loadSymbolPeriod()
  })
  
  // 监听币种变化
  const symbol = derived(save, ($save) => $save.symbol.ticker);
  const stopSymbol = symbol.subscribe(() => {
    if ($ctx.loadingKLine) return
    if(customLoad){
      fireLoadBump();
      return;
    }
    loadSymbolPeriod()
  })

  // 监听主题变化
  const theme = derived(save, ($save) => $save.theme);
  const stopTheme = theme.subscribe((new_val) => {
    console.log('theme change', new_val)
    // 加载新指标时，修改默认颜色
    if(new_val == 'light'){
      $save.colorLong = 'green'
      $save.colorShort = 'red'
    }
    else{
      $save.colorLong = 'green'
      $save.colorShort = 'rgb(255,135,8)'
    }
    const styles = getThemeStyles($save.theme)
    _.merge(styles, $state.snapshot($save.styles))
    $chart?.setStyles(styles)
  })
  
  const timespan = derived(save, ($save) => $save.period.timespan);
  $effect(() => {
    if (!$chart) return;
    $chart.setCustomApi({ formatDate: makeFormatDate($timespan, $displayTimezone) });
    $chart.setTimezone($displayTimezone);
  });

  // 监听数据加载动作
  const fireOhlcv = derived(ctx, ($ctx) => $ctx.fireOhlcv);
  let historyRequest = 0;
  const stopOhlcv = fireOhlcv.subscribe(async () => {
    if($ctx.timeStart && $ctx.timeEnd){
      const { timeStart, timeEnd } = $ctx
      $ctx.timeStart = 0
      $ctx.timeEnd = 0
      await loadKlineRange($save.symbol, $save.period, timeStart, timeEnd)
    }
    else{
      await customLoadKline()
    }
  })

  const fireResize = derived(ctx, ($ctx) => $ctx.fireResize);
  const stopResize = fireResize.subscribe(() => {
    $chart?.resize();
  })

  export function getChart(): Nullable<kc.Chart>{
    return $chart
  }

</script>

<div class="kline-main {className}" data-theme="{$save.theme}" onclick={() => $ctx.clickChart += 1}>
  <div class="alerts-container">
    {#each $alerts as alert (alert.id)}
      <Alert type={alert.type} text={alert.text}/>
    {/each}
  </div>
  <MenuBar customLoad={customLoad} loadBump={loadBump}/>
  <div class="kline-content">
    {#if $save.showDrawBar}
      <DrawBar bind:this={drawBarRef}/>
    {/if}
    <div bind:this={chartRef} class="kline-widget" role="application"
         onkeydown={(e) => e.key === 'Delete' && drawBarRef?.clickRemove()}></div>
  </div>
</div>

<style>
  .kline-main{
    flex: 1;
    display: flex;
    flex-direction: column;
    position: relative;
    color: var(--text-color);
    background-color: var(--background-color);
  }

  .kline-content{
    flex: 1;
    display: flex;
    flex-direction: row;
    width: 100%;
    height: var(--widget-height);
  }

  .kline-widget{
    flex: 1;
    width: var(--widget-width);
    height: var(--widget-height);
    margin-left: 0;
    overflow: hidden;
  }

  :host {
    --period-bar-height: 38px;
    --drawing-bar-width: 52px;
    --widget-width: calc(100% - var(--drawing-bar-width));
    --widget-height: calc(100% - var(--period-bar-height));
  }

  [data-theme="light"] {
    --primary-color: #1677ff;
    --selected-color: fade(#1677ff, 15%);
    --hover-background-color: rgba(22, 119, 255, 0.15);
    --background-color: #ffffff;
    --popover-background-color: #ffffff;
    --text-color: #051441;
    --text-second-color: #76808F;
    --border-color: #ebedf1;
  }
  [data-theme="dark"] {
    --primary-color: #1677ff;
    --selected-color: fade(#1677ff, 15%);
    --hover-background-color: rgba(22, 119, 255, 0.15);
    --background-color: #151517;
    --popover-background-color: #1c1c1f;
    --text-color: #cccccc;
    --text-second-color: #929AA5;
    --border-color: #292929;
  }


  @font-face {
    font-family: 'icomoon';
    src:  url('/fonts/icomoon.eot?f4efml');
    src:  url('/fonts/icomoon.eot?f4efml#iefix') format('embedded-opentype'),
      url('/fonts/icomoon.ttf?f4efml') format('truetype'),
      url('/fonts/icomoon.woff?f4efml') format('woff'),
      url('/fonts/icomoon.svg?f4efml#icomoon') format('svg');
    font-weight: normal;
    font-style: normal;
    font-display: block;
  }

  [class^="icon-"], [class*=" icon-"] {
    /* use !important to prevent issues with browser extensions that change fonts */
    font-family: 'icomoon' !important;
    speak: never;
    font-style: normal;
    font-weight: normal;
    font-variant: normal;
    text-transform: none;
    line-height: 1;

    /* Better Font Rendering =========== */
    -webkit-font-smoothing: antialiased;
    -moz-osx-font-smoothing: grayscale;
  }

  .icon-icon-close:before {
    content: "\e900";
    color: #fff;
  }
  .icon-icon-invisible:before {
    content: "\e901";
    color: #fff;
  }
  .icon-icon-setting:before {
    content: "\e902";
    color: #fff;
  }
  .icon-icon-visible:before {
    content: "\e903";
    color: #fff;
  }

</style>
