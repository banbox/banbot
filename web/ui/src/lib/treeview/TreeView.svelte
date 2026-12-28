<script lang="ts" module>
	import type { Node, Tree, MenuItem, MenuClickEvent } from './types';
	import { menuKeys } from '$lib/ui/a11y';
	import Icon from '../Icon.svelte';

	function traverseNodes(tree: Tree, nodes: string[], parentNodeId?: string) {
		if (!nodes) return;
		nodes.forEach((nodeId) => {
			const node: Node | undefined = tree[nodeId];
			if (!node) return;

			node.parentNodeId = parentNodeId;
			if (node.children?.length) {
				traverseNodes(tree, node.children, node.id);
			}
		});
	}
</script>

<script lang="ts">
	import TreeNode from './TreeNode.svelte';

	let {
		tree,
		click,
		collapseControlled = false,
		treeClass = '',
		treeNodeClass = '',
		childrenContainerClass = '',
		childPaddingLeft = '0.7rem',
		active = '',
		onMenu,
		onMenuClick
	}: {
		tree: Tree;
		collapseControlled?: boolean;
		treeClass?: string;
		treeNodeClass?: string;
		childrenContainerClass?: string;
		childPaddingLeft?: string;
		active?: string;
		click?: (event: { node: Node; collapsed: boolean }) => void;
		onMenu?: (node: Node) => MenuItem[];
		onMenuClick?: (event: MenuClickEvent) => void;
	} = $props();

	let activeMenuId = $state('');
	let showMenu = $state(false);
	let menuX = $state(0);
	let menuY = $state(0);
	let menuItems: MenuItem[] = $state([]);

	// every tree passed in needs its parent links, not only the first
	$effect.pre(() => traverseNodes(tree, tree.children));

	function handleNodeClick(event: { node: Node; collapsed: boolean }) {
		const { node, collapsed } = event;

		if (!collapseControlled) {
			tree[node.id].collapsed = collapsed;
		}
		activeMenuId = '';
		click?.(event);
	}

	function handleOnMenu(node: Node): MenuItem[] {
		activeMenuId = node.id;
		return onMenu?.(node) ?? [];
	}

	function handleContextMenu(e: MouseEvent) {
		if (e.target === e.currentTarget) {
			e.preventDefault();
			activeMenuId = 'root';

			menuItems = onMenu?.({ id: 'root', name: '', type: 'container' }) ?? [];
			if (menuItems.length) {
				menuX = e.clientX;
				menuY = e.clientY;
				showMenu = true;
			}
		}
	}

	function handleMenuClick(event: MouseEvent, key: string) {
		event.stopPropagation();
		showMenu = false;
		onMenuClick?.({ node: { id: 'root', name: '', type: 'container' }, key });
	}

	function handleWindowClick() {
		showMenu = false;
	}
</script>

<svelte:window onclick={handleWindowClick} />

<div class={'tree-view flex-1 ' + treeClass} oncontextmenu={handleContextMenu}>
	{#each tree.children as nodeId (nodeId)}
		{#if tree[nodeId]}
			<TreeNode
				{tree}
				node={tree[nodeId]}
				{active}
				{activeMenuId}
				{collapseControlled}
				{treeNodeClass}
				{childrenContainerClass}
				{childPaddingLeft}
				onMenu={handleOnMenu}
				{onMenuClick}
				click={handleNodeClick}
			/>
		{/if}
	{/each}
</div>

{#if showMenu}
	<div
		class="context-menu"
		role="menu"
		tabindex="-1"
		style="left: {menuX}px; top: {menuY}px"
		use:menuKeys={() => (showMenu = false)}
	>
		{#each menuItems as item, _i (_i)}
			<div
				class="menu-item"
				role="menuitem"
				tabindex="-1"
				onclick={(e) => handleMenuClick(e, item.key)}
			>
				{#if item.icon}
					<div class="menu-icon">
						<Icon name={item.icon} />
					</div>
				{/if}
				<span>{item.text}</span>
			</div>
		{/each}
	</div>
{/if}

<style>
	.context-menu {
		position: fixed;
		background: var(--color-base-100);
		border: 1px solid var(--color-base-300);
		border-radius: var(--radius-box);
		padding: 0.25rem;
		min-width: 10rem;
		box-shadow: 0 10px 28px -10px rgb(0 0 0 / 0.3);
		z-index: 1000;
	}

	:global(:root[data-theme='dark']) .context-menu {
		background: var(--color-base-200);
	}

	.menu-icon {
		width: 1rem;
		height: 1rem;
		display: flex;
		align-items: center;
		justify-content: center;
	}

	.menu-item {
		padding: 0.375rem 0.75rem;
		display: flex;
		align-items: center;
		gap: 0.5rem;
		cursor: pointer;
		border-radius: var(--radius-field);
		height: 1.75rem;
		font-size: 0.8125rem;
		line-height: 1rem;
	}

	.menu-item:hover {
		background-color: var(--bb-hover);
	}
</style>
