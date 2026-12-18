<script lang="ts" module>
	import Pagination from '$lib/ui/Pagination.svelte';
	export { pagination };
</script>

<!-- 兼容旧调用：{@render pagination(total, pageSize, page, onPage, onSize, nextDisabled)}；新代码直接用 $lib/ui 的 <Pagination> -->
{#snippet pagination(
	total: number,
	pageSize: number,
	currentPage: number,
	onPageChange: (newPage: number) => void,
	onPageSizeChange: (newSize: number) => void,
	nextDisabled = false
)}
	<Pagination
		{total}
		{pageSize}
		page={currentPage}
		{nextDisabled}
		onpage={onPageChange}
		onsize={onPageSizeChange}
	/>
{/snippet}
