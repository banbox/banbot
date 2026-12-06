<script lang="ts" module>
  import * as m from '$lib/paraglide/messages.js'
  export {pagination}
</script>

{#snippet pagination(total: number, pageSize: number, currentPage: number, onPageChange: (newPage: number) => void, onPageSizeChange: (newSize: number) => void, nextDisabled = false)}
  <div class="flex flex-wrap items-center justify-between gap-2 text-[0.8125rem]">
    <label class="flex items-center gap-2">
      <span class="bb-muted">{m.page_size()}</span>
      <input type="number" class="input input-sm w-20" value={pageSize} onchange={e => onPageSizeChange(Number(e.currentTarget.value))} />
    </label>
    <div class="join">
      <button type="button" class="join-item btn btn-sm" disabled={currentPage === 1}
              onclick={() => onPageChange(currentPage - 1)}>
        {m.prev_page()}
      </button>
      {#if total > 0}
      <span class="join-item num flex items-center border-y border-base-300 px-3 bb-muted">
        {currentPage} / {Math.ceil(total / pageSize)}
      </span>
      {/if}
      <button type="button" class="join-item btn btn-sm" disabled={nextDisabled || (total > 0 && currentPage >= Math.ceil(total / pageSize))}
              onclick={() => onPageChange(currentPage + 1)}>
        {m.next_page()}
      </button>
    </div>
  </div>
{/snippet}
