<script lang="ts">
  import Modal from "./Modal.svelte"
  import PickList from "./PickList.svelte"
  import Icon from '$lib/Icon.svelte';
  import { getContext } from "svelte";
  import * as m from '$lib/paraglide/messages.js'
	import { ChartSave, ChartCtx } from "./chart";
  import type { Writable } from "svelte/store";
	import type { SymbolInfo } from "./types";

  let { show = $bindable() } = $props();

  const title = m.symbol_search();

  const ctx = getContext('ctx') as Writable<ChartCtx>;
  const save = getContext('save') as Writable<ChartSave>;

  function matches(symbol: SymbolInfo, keyword: string) {
    return symbol.ticker.toLowerCase().includes(keyword)
      || !!symbol.shortName?.toLowerCase().includes(keyword)
      || !!symbol.name?.toLowerCase().includes(keyword);
  }

  function isCurrent(symbol: SymbolInfo) {
    return symbol.ticker === $save.symbol.ticker && symbol.exchange === $save.symbol.exchange
      && symbol.market === $save.symbol.market;
  }

  function clickItem(item: SymbolInfo){
    $ctx.clickSymbolPeriod += 1;
    $save.symbol = item;
    show = false;
  }
</script>

<Modal {title} width={460} bind:show={show} buttons={[]}>
  <PickList items={$save.allSymbols} key={(s) => `${s.exchange}/${s.market}/${s.ticker}`} filter={matches} pick={clickItem}
    selected={isCurrent} loading={$ctx.loadingPairs} placeholder={m.kline_search_symbol()}>
    {#snippet row(symbol)}
      {#if symbol.logo}
        <img src={symbol.logo} alt="" class="size-4 shrink-0 rounded-full" />
      {/if}
      <span class="min-w-0 flex-1 truncate" class:font-semibold={isCurrent(symbol)}>{symbol.shortName ?? symbol.ticker}</span>
      {#if isCurrent(symbol)}<Icon name="check" class="size-4 shrink-0 text-primary" />{/if}
      <span class="shrink-0 text-xs bb-subtle">{[symbol.exchange, symbol.market].filter(Boolean).join(' · ')}</span>
    {/snippet}
  </PickList>
</Modal>
