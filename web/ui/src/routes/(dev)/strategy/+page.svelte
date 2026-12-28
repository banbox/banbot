<script lang="ts">
	import { tabKeys } from '$lib/ui/a11y';
	import { onDestroy, onMount, untrack } from 'svelte';
	import { page } from '$app/state';
	import { TreeView, type Tree, type Node, buildTree } from '$lib/treeview';
	import Icon from '$lib/Icon.svelte';
	import { EmptyState } from '$lib/ui';
	import * as m from '../../../lib/paraglide/messages.js';
	import { getApi, postApi } from '$lib/netio';
	import { writable } from 'svelte/store';
	import { type Writable } from 'svelte/store';
	import { alerts } from '$lib/stores/alerts';
	import { modals } from '$lib/stores/modals';
	import CodeMirror from '$lib/dev/CodeMirror.svelte';
	import { clickCompile } from '$lib/dev/common';
	import { site } from '$lib/stores/site';
	import { localizeHref } from '$lib/paraglide/runtime';
	import { safeStrategyPath } from '../../../lib/palette/results';
	import { findFolder } from '../../../lib/dev/strategy_tree';

	interface FileOp {
		op: string;
		path: string;
		target?: string;
	}

	interface EditTab {
		path: string;
		name: string;
		content: string;
		digest: string;
		saveQueue?: Promise<void>;
	}

	const FILE_OPERATIONS = {
		FOLDER: [
			{ key: 'newFile', text: m.new_file(), icon: '(empty)' },
			{ key: 'newFolder', text: m.new_folder(), icon: '(empty)' },
			{ key: 'rename', text: m.rename(), icon: '(empty)' },
			{ key: 'cut', text: m.cut(), icon: 'cut' },
			{ key: 'copy', text: m.copy(), icon: 'doc-copy' },
			{ key: 'paste', text: m.paste(), icon: 'doc-paste' },
			{ key: 'delete', text: m.delete_(), icon: 'trash' }
		],
		FILE: [
			{ key: 'rename', text: m.rename(), icon: '(empty)' },
			{ key: 'cut', text: m.cut(), icon: 'cut' },
			{ key: 'copy', text: m.copy(), icon: 'doc-copy' },
			{ key: 'delete', text: m.delete_(), icon: 'trash' }
		],
		ROOT: [
			{ key: 'newFile', text: m.new_file(), icon: '(empty)' },
			{ key: 'newFolder', text: m.new_folder(), icon: '(empty)' },
			{ key: 'paste', text: m.paste(), icon: 'doc-paste' }
		]
	};

	let treeData: Writable<Tree> = writable({
		children: []
	});
	let treeActive = $state('');
	let treeLoaded = $state(false);
	let showCreateInput = $state(false);
	let agentScaffold = $state(false);
	let creatingStrategy = $state(false);
	let strategyNameTip = $state('ex: Trend:MaCross');
	let foldName = $state('');
	let strategyNameInput = $state<HTMLInputElement>();
	let clipboardOp: { op: 'cut' | 'copy'; sourceId: string } | null = $state(null);
	let tabs: Writable<EditTab[]> = writable([]);
	let activeTab: Writable<number> = writable(0);
	let editor: CodeMirror | null = $state(null);
	// 保存状态只用于工具条展示；pendingSaves 统计排队中的自动保存
	let saveState = $state<'idle' | 'saving' | 'saved' | 'failed'>('idle');
	let pendingSaves = 0;
	let showTree = $state(true);
	const activePath = $derived($tabs[$activeTab]?.path ?? '');
	const activeDir = $derived(
		activePath.includes('/') ? activePath.slice(0, activePath.lastIndexOf('/') + 1) : ''
	);
	const needBuild = $derived($site.dirtyBin || $site.compileNeed);

	// 在 interface EditTab 后添加常量
	const MAX_TABS = 7;

	// 在 script 标签内添加搜索相关的状态
	let searchText = $state('');
	let filteredTreeData: Writable<Tree> = writable({
		children: []
	});

	// 创建一个计算属性来存储过滤后的树
	$effect(() => {
		// dont delete this line
		console.debug($treeData.children.length, searchText);
		setTimeout(() => {
			filteredTreeData.set(filterTree($treeData, searchText));
		}, 0);
	});

	// 添加搜索过滤函数
	function filterTree(tree: Tree, keyword: string): Tree {
		if (!keyword) return tree;

		const filtered: Tree = {
			children: []
		};

		// 检查节点是否匹配搜索文本
		function isMatch(node: Node): boolean {
			const fileName = node.name.toLowerCase();
			return fileName.includes(keyword.toLowerCase());
		}

		// 递归检查节点及其子节点
		function processNode(nodeId: string): boolean {
			const node = tree[nodeId];
			if (!node) return false;

			// 复制节点
			filtered[nodeId] = { ...node };

			if (node.children) {
				// 处理文件夹
				const matchingChildren = node.children.filter((id: string) => processNode(id));
				if (matchingChildren.length > 0) {
					filtered[nodeId].children = matchingChildren;
					filtered[nodeId].collapsed = false; // 展开包含匹配项的文件夹
					return true;
				}
			}

			// 对于文件，直接检查是否匹配
			const matches = isMatch(node);
			if (!matches) {
				delete filtered[nodeId];
			}
			return matches;
		}

		// 处理根节点的所有子节点
		filtered.children = tree.children.filter((childId) => processNode(childId));

		return filtered;
	}

	function handleTreeMenu(node: Node) {
		if (node.id === 'root') {
			return clipboardOp
				? FILE_OPERATIONS.ROOT
				: FILE_OPERATIONS.ROOT.filter((op) => op.key !== 'paste');
		}
		const isDir = node.id.endsWith('/');
		return isDir ? FILE_OPERATIONS.FOLDER : FILE_OPERATIONS.FILE;
	}

	async function refreshTree() {
		const result = await getApi('/dev/strat_tree');
		if (result.items) {
			treeData.set(buildTree(result.items));
		} else {
			console.error('refresh tree failed', result);
		}
	}

	async function handleTreeMenuClick(event: { node: Node; key: string }) {
		const { node, key } = event;
		const path = node.id === 'root' ? '' : node.id;

		if (key === 'cut' || key === 'copy') {
			clipboardOp = { op: key, sourceId: path };
			return;
		}

		let data: FileOp = { op: key, path };

		// 处理粘贴操作
		if (key === 'paste') {
			if (!clipboardOp) {
				alerts.error(m.no_paste_src());
				return;
			}
			const operation = clipboardOp.op === 'cut' ? m.cut() : m.copy();
			if (
				!(await modals.confirm(
					m.confirm_file_target({ src: clipboardOp.sourceId, op: operation, target: path })
				))
			) {
				return;
			}

			data.target = path;
			data.op = clipboardOp.op;
			data.path = clipboardOp.sourceId;
			clipboardOp = null;
		}

		// 处理需要用户输入的操作
		if (['rename', 'newFile', 'newFolder'].includes(key)) {
			const newName = await prompt(m.input_file_name());
			if (!newName) return;
			data.target = newName;
		}

		if (key === 'delete') {
			if (!(await modals.confirm(m.confirm_delete({ src: path })))) {
				return;
			}
		}

		// Rename, move and delete retire the old path: finish pending saves first, then close its tabs.
		const retired = ['rename', 'cut', 'delete'].includes(data.op) ? data.path : '';
		if (retired) {
			editor?.flushChanges();
			await Promise.all($tabs.map((tab) => tab.saveQueue));
		}

		let rsp = await postApi('/dev/file_op', data);
		if (rsp.code != 200) {
			alerts.error(rsp.msg || 'operation failed');
			return;
		} else {
			if (retired) closeTabsUnder(retired);
			await refreshTree();
		}
	}

	function closeTabsUnder(path: string) {
		const gone = (p: string) => (path.endsWith('/') ? p.startsWith(path) : p === path);
		if (!$tabs.some((tab) => gone(tab.path))) return;
		const active = $tabs[$activeTab]?.path;
		const newTabs = $tabs.filter((tab) => !gone(tab.path));
		const kept = newTabs.findIndex((tab) => tab.path === active);
		$activeTab = kept >= 0 ? kept : Math.max(0, newTabs.length - 1);
		tabs.set(newTabs);
		if (kept < 0 && newTabs[$activeTab]) void openFile(newTabs[$activeTab].path);
	}

	// 添加 Ctrl+S 保存事件监听
	function onSaveKey(e: KeyboardEvent) {
		if ((e.ctrlKey || e.metaKey) && e.key === 's') {
			e.preventDefault();
			alerts.success(m.already_saved());
		}
	}

	onMount(async () => {
		await refreshTree();
		treeLoaded = true;
	});

	$effect(() => {
		const path = page.url.searchParams.get('path');
		if (!path || !treeLoaded) return;
		const node = untrack(() => (safeStrategyPath(path) ? $treeData[path] : undefined));
		if (node)
			void untrack(() =>
				onTreeClick({ node, collapsed: false }, () => page.url.searchParams.get('path') === path)
			);
		else untrack(() => alerts.error(m.palette_strategy_unavailable()));
	});

	// 当前打开的文件在文件树里可见并高亮：展开它的各级祖先目录。
	// TreeNode 只在挂载时读取 collapsed，所以展开状态有变化时重建一次文件树。
	let treeRevision = $state(0);
	$effect(() => {
		const path = activePath;
		const tree = $treeData;
		if (!path || !treeLoaded || !tree[path]) return;
		untrack(() => {
			treeActive = path;
			const parts = path.split('/').slice(0, -1);
			let opened = false;
			for (let depth = 1; depth <= parts.length; depth++) {
				const dir = tree[parts.slice(0, depth).join('/') + '/'];
				if (dir?.collapsed) {
					dir.collapsed = false;
					opened = true;
				}
			}
			if (opened) treeRevision += 1;
			setTimeout(
				() =>
					document
						.querySelector('#strategy-tree .tree-view_content.active')
						?.scrollIntoView({ block: 'nearest' }),
				50
			);
		});
	});

	onDestroy(() => {
		editor?.flushChanges();
		if ($site.dirtyBin) {
			alerts.warning(m.code_modified_need_build(), 2);
			$site.compileNeed = true;
		}
	});

	async function onTreeClick(event: { node: Node; collapsed: boolean }, isCurrent = () => true) {
		treeActive = event.node.id;
		if (treeActive.endsWith('/')) {
			foldName = treeActive.split('/').filter(Boolean).pop() || '';
		} else {
			const pathParts = treeActive.split('/');
			pathParts.pop(); // 移除文件名
			foldName = pathParts.pop() || ''; // 获取文件夹名称
		}
		if (foldName) {
			strategyNameTip = `MaCross`;
		} else {
			strategyNameTip = 'ex: Trend:MaCross';
		}

		if (!treeActive.endsWith('/')) {
			// 窄屏下文件树覆盖在编辑器上，选中文件后收起
			if (window.matchMedia('(max-width: 767px)').matches) showTree = false;
			await openFile(treeActive, isCurrent);
		}
	}

	async function openFile(path: string, isCurrent = () => true) {
		const tabIdx = $tabs.findIndex((tab) => tab.path === path);
		const name = path.split('/').pop() || '';

		if (tabIdx === -1) {
			// 获取文件内容
			const result = await getApi('/dev/text', { path });
			if (!isCurrent()) return;
			if (result.code !== 200) {
				alerts.error(m.palette_strategy_unavailable());
				return;
			}
			const content = result.data || '';

			// 检查是否达到最大标签页数量
			if ($tabs.length >= MAX_TABS) {
				editor?.flushChanges();
				// 移除最早的标签页
				tabs.update((tabs) => tabs.slice(1));
				if ($activeTab > 0) {
					$activeTab--;
				}
			}

			// 添加新标签页
			tabs.update((tabs) => [...tabs, { path, name, content, digest: result.digest ?? '' }]);
			$activeTab = $tabs.length - 1;
		} else {
			$activeTab = tabIdx;
		}
		editor?.setValue(path, $tabs[$activeTab].content);
	}

	function clickTab(idx: number) {
		$activeTab = idx;
		openFile($tabs[idx].path);
	}

	function handleCreateClick() {
		agentScaffold = false;
		showCreateInput = true;
		showTree = true;
		// 等待DOM更新后聚焦输入框
		setTimeout(() => strategyNameInput?.focus(), 0);
	}

	async function onCreateStrategy() {
		if (creatingStrategy) return;
		const input = strategyNameInput?.value ?? '';
		const parts = input.split(':');

		const namePattern = /^[a-zA-Z][a-zA-Z0-9_]+$/;
		let targetFolder = '';
		let strategyName = '';
		// 检查格式是否为 folder:strategy
		if (foldName) {
			if (parts.length !== 1) {
				alerts.error(m.only_strat_need());
				return;
			}
			if (treeActive.endsWith('/')) {
				targetFolder = treeActive;
			} else {
				const pathParts = treeActive.split('/');
				pathParts.pop(); // 移除文件名
				targetFolder = pathParts.join('/') + '/'; // 获取文件夹名称
			}
			strategyName = parts[0];
		} else {
			if (parts.length !== 2) {
				alerts.error(m.bad_strat_name());
				return;
			}
			const [folderName, strategy] = parts;
			// 验证文件夹名和策略名
			if (!namePattern.test(folderName)) {
				alerts.error(m.folder() + ': ' + m.bad_strat_ptn());
				return;
			}

			// 在树据中查找目标文件夹
			targetFolder = findFolder(Object.keys($treeData), folderName) ?? '';
			strategyName = strategy;
		}

		if (!namePattern.test(strategyName)) {
			alerts.error(m.strategy() + ': ' + m.bad_strat_ptn());
			return;
		}

		creatingStrategy = true;
		try {
			// a new project has no folder yet: create the one the input names
			if (!targetFolder) {
				const folder = parts[0];
				const made = await postApi('/dev/file_op', { op: 'newFolder', path: '', target: folder });
				if (made.code !== 200) {
					alerts.error(made.msg || m.create_strat_failed());
					return;
				}
				targetFolder = folder + '/';
			}
			const rsp = await postApi('/dev/new_strat', {
				folder: targetFolder,
				name: strategyName,
				agent_scaffold: agentScaffold
			});
			if (rsp.code !== 200) {
				alerts.error(rsp.msg || m.create_strat_failed());
				return;
			}
			showCreateInput = false;
			alerts.success(m.create_strat_ok());
			await refreshTree();
			await openFile(targetFolder + strategyName + '.go');
		} finally {
			creatingStrategy = false;
		}
	}

	function onTextChange(value: string, path?: string) {
		const tab = $tabs.find((tab) => tab.path === path);
		if (tab) {
			tab.content = value;
			pendingSaves++;
			saveState = 'saving';
			// Serialize this tab's autosaves so each edit uses the last accepted version.
			tab.saveQueue = (tab.saveQueue ?? Promise.resolve()).then(async () => {
				const rsp = await postApi('/dev/save_text', {
					path: tab.path,
					content: value,
					digest: tab.digest
				});
				pendingSaves--;
				if (rsp.code !== 200) {
					console.error('save file failed', rsp);
					alerts.error(rsp.msg || 'save file failed');
					saveState = 'failed';
				} else {
					tab.digest = rsp.digest;
					if (tab.path.endsWith('.go')) {
						$site.dirtyBin = true;
					}
					if (saveState !== 'failed' || pendingSaves === 0)
						saveState = pendingSaves > 0 ? 'saving' : 'saved';
				}
			});
		}
	}

	function retrySave() {
		const tab = $tabs.find((tab) => tab.path === activePath);
		if (tab) onTextChange(tab.content, tab.path);
	}

	function closeTab(idx: number, event: MouseEvent) {
		event.stopPropagation();
		editor?.flushChanges();
		const newTabs = $tabs.toSpliced(idx, 1);
		const reopen = $activeTab === idx;
		if (reopen) $activeTab = Math.max(0, Math.min($activeTab, newTabs.length - 1));
		else if ($activeTab > idx) $activeTab--;
		tabs.set(newTabs);
		// openFile reads $tabs, so the list must be updated first
		if (reopen && newTabs[$activeTab]) void openFile(newTabs[$activeTab].path);
	}

	// 添加关闭所有标签页的函数
	function closeAllTabs() {
		editor?.flushChanges();
		tabs.set([]);
		$activeTab = 0;
	}
</script>

<svelte:window onkeydown={onSaveKey} />

<svelte:head><title>{m.strategy()} · Banbot</title></svelte:head>

<div class="flex h-[calc(100dvh-var(--bb-topbar-h))] min-h-0 min-w-0 flex-col">
	<!-- 工具条：文件路径、保存状态、编译、去回测 -->
	<div class="flex h-10 shrink-0 items-center gap-2 border-b border-base-300 px-2">
		<button
			type="button"
			class="btn btn-ghost btn-sm btn-square"
			aria-label={m.dev_strat_toggle_files()}
			title={m.dev_strat_toggle_files()}
			aria-expanded={showTree}
			aria-controls="strategy-tree"
			onclick={() => (showTree = !showTree)}
		>
			<Icon name="panel-left" class="size-[1.125rem]" />
		</button>
		<div class="flex min-w-0 flex-1 items-center gap-3">
			{#if activePath}
				<span class="min-w-0 truncate font-mono text-xs" title={activePath}>
					<span class="bb-subtle">{activeDir}</span>{activePath.slice(activeDir.length)}
				</span>
				<span
					class="flex shrink-0 items-center gap-1 text-xs"
					role="status"
					class:text-error={saveState === 'failed'}
					class:bb-subtle={saveState !== 'failed'}
				>
					{#if saveState === 'saving'}
						<span class="loading loading-spinner loading-xs" aria-hidden="true"></span>
						<span class="max-sm:sr-only">{m.dev_strat_saving()}</span>
					{:else if saveState === 'saved'}
						<Icon name="check" class="size-3.5" /><span class="max-sm:sr-only"
							>{m.dev_strat_saved()}</span
						>
					{:else if saveState === 'failed'}
						<Icon name="alert" class="size-3.5" /><span>{m.dev_strat_save_failed()}</span>
						<button type="button" class="btn btn-ghost btn-xs" onclick={retrySave}
							>{m.u5_factor_retry()}</button
						>
					{:else}
						<span class="max-sm:hidden">{m.dev_strat_autosave()}</span>
					{/if}
				</span>
			{:else}
				<span class="text-sm font-semibold">{m.strategy()}</span>
			{/if}
		</div>
		{#if needBuild}
			<button
				type="button"
				class="badge badge-soft badge-warning badge-sm shrink-0 cursor-pointer"
				title={m.dev_strat_need_build()}
				onclick={() => void clickCompile()}
			>
				<span class="max-sm:sr-only">{m.dev_strat_need_build()}</span>
				<span class="size-1.5 rounded-full bg-warning sm:hidden" aria-hidden="true"></span>
			</button>
		{/if}
		<a class="btn btn-sm" href={localizeHref('/backtest/new')}>
			<span>{m.dev_strat_go_backtest()}</span><Icon name="arrow-right" class="size-4" />
		</a>
	</div>

	<div class="relative flex min-h-0 flex-1">
		<h1 class="sr-only">{m.strategy()}</h1>
		<!-- 文件树 -->
		<aside
			id="strategy-tree"
			aria-label={m.dev_strat_files()}
			class:hidden={!showTree}
			class="flex w-64 shrink-0 flex-col lg:w-72 xl:w-80 border-r border-base-300 bg-base-100 max-md:absolute max-md:inset-0 max-md:z-10 max-md:w-auto max-md:border-r-0"
		>
			<div class="flex shrink-0 items-center gap-1 border-b border-base-300 p-2">
				<label class="input input-sm flex min-w-0 flex-1 items-center gap-1.5">
					<Icon name="search" class="size-3.5 shrink-0 bb-subtle" />
					<input
						type="search"
						id="strategy-search"
						class="min-w-0 grow"
						placeholder={m.dev_strat_search_files()}
						aria-label={m.dev_strat_search_files()}
						bind:value={searchText}
					/>
				</label>
				<button
					type="button"
					class="btn btn-ghost btn-sm btn-square"
					aria-label={m.create_new_strategy()}
					title={m.create_new_strategy()}
					aria-expanded={showCreateInput}
					onclick={handleCreateClick}
				>
					<Icon name="plus" class="size-4" />
				</button>
			</div>

			{#if showCreateInput}
				<form
					class="flex shrink-0 flex-col gap-2 border-b border-base-300 bg-base-200 p-2"
					onsubmit={(event) => {
						event.preventDefault();
						void onCreateStrategy();
					}}
				>
					<label class="flex flex-col gap-1 text-[0.8125rem]">
						<span class="bb-muted">{m.dev_strat_name_label()}</span>
						<span class="input input-sm flex w-full min-w-0 items-center gap-1">
							{#if foldName}<span class="shrink-0 font-mono text-xs bb-subtle">{foldName}:</span
								>{/if}
							<input
								class="min-w-0 grow font-mono text-xs"
								bind:this={strategyNameInput}
								type="text"
								placeholder={strategyNameTip}
								disabled={creatingStrategy}
								spellcheck="false"
								autocomplete="off"
							/>
						</span>
					</label>
					<label class="flex items-start gap-2 text-xs">
						<input
							class="checkbox checkbox-xs mt-0.5 shrink-0"
							type="checkbox"
							bind:checked={agentScaffold}
							disabled={creatingStrategy}
						/>
						<span>{m.add_agent_scaffold()}</span>
					</label>
					<div class="flex justify-end gap-2">
						<button
							type="button"
							class="btn btn-ghost btn-xs"
							disabled={creatingStrategy}
							onclick={() => (showCreateInput = false)}>{m.cancel()}</button
						>
						<button
							type="submit"
							class="btn btn-xs relative"
							disabled={creatingStrategy}
							aria-busy={creatingStrategy}
						>
							<span class:invisible={creatingStrategy}>{m.create()}</span>
							{#if creatingStrategy}<span
									class="loading loading-spinner loading-xs absolute"
									aria-hidden="true"
								></span>{/if}
						</button>
					</div>
				</form>
			{/if}

			<div class="flex min-h-0 flex-1 flex-col overflow-auto p-1.5">
				{#if !treeLoaded}
					<div class="flex flex-col gap-2 p-2" role="status" aria-label={m.loading()}>
						<span class="skeleton h-4 w-32"></span>
						<span class="skeleton h-4 w-40"></span>
						<span class="skeleton h-4 w-28"></span>
					</div>
				{:else if !$filteredTreeData.children.length}
					<p class="p-2 text-[0.8125rem] bb-muted">
						{searchText ? m.dev_strat_tree_no_match() : m.dev_strat_tree_empty()}
					</p>
				{/if}
				{#key treeRevision}
					<TreeView
						tree={$filteredTreeData}
						active={treeActive}
						click={onTreeClick}
						treeClass="gap-px"
						onMenu={handleTreeMenu}
						onMenuClick={handleTreeMenuClick}
					/>
				{/key}
			</div>
		</aside>

		<!-- 编辑区 -->
		<div class="flex min-w-0 flex-1 flex-col">
			<!-- 编辑器始终渲染，但通过CSS控制显示/隐藏 -->
			<div class="flex min-h-0 flex-1 flex-col" class:hidden={$tabs.length === 0}>
				<div class="flex h-8 shrink-0 items-stretch border-b border-base-300 bg-base-200">
					<div class="flex min-w-0 flex-1 items-stretch overflow-x-auto" role="tablist" use:tabKeys>
						{#each $tabs as tab, i (tab.path)}
							<div class="editor-tab group" class:active={i === $activeTab}>
								<button
									type="button"
									role="tab"
									aria-selected={i === $activeTab}
									title={tab.path}
									class="min-w-0 truncate py-1 pl-3 text-[0.8125rem]"
									onclick={() => clickTab(i)}>{tab.name}</button
								>
								<button
									type="button"
									class="editor-tab-close"
									aria-label={m.dev_strat_close_tab({ name: tab.name })}
									title={m.close()}
									onclick={(e) => closeTab(i, e)}
								>
									<Icon name="x" class="size-3.5" />
								</button>
							</div>
						{/each}
					</div>
					{#if $tabs.length > 1}
						<button
							type="button"
							class="btn btn-ghost btn-xs my-auto mr-1 shrink-0"
							onclick={closeAllTabs}
						>
							{m.dev_strat_close_all_tabs()}
						</button>
					{/if}
				</div>
				<div class="relative min-h-0 flex-1">
					<div class="absolute inset-0">
						<CodeMirror bind:this={editor} change={onTextChange} class="h-full" />
					</div>
				</div>
			</div>

			<!-- 空状态：没有打开的文件 -->
			{#if $tabs.length === 0}
				<div class="flex flex-1 flex-col items-center justify-center overflow-auto p-4">
					<EmptyState
						icon="code"
						title={m.dev_strat_empty_title()}
						description={m.dev_strat_empty_desc()}
					>
						<button type="button" class="btn btn-sm btn-primary" onclick={handleCreateClick}>
							<Icon name="plus" class="size-4" />{m.create_new_strategy()}
						</button>
						<a
							href="https://github.com/banbox/banstrats"
							target="_blank"
							rel="noreferrer"
							class="btn btn-sm"
						>
							{m.browse_example_strategy()}<Icon name="external" class="size-3.5" />
						</a>
					</EmptyState>
				</div>
			{/if}
		</div>
	</div>
</div>

<style>
	.editor-tab {
		display: flex;
		align-items: center;
		flex: none;
		max-width: 14rem;
		border-right: 1px solid var(--color-base-300);
		color: var(--bb-muted);
		transition:
			background-color 150ms var(--bb-ease),
			color 150ms var(--bb-ease);
	}
	.editor-tab:hover {
		background: var(--bb-hover);
		color: var(--color-base-content);
	}
	.editor-tab.active {
		background: var(--color-base-100);
		color: var(--bb-link);
		font-weight: 600;
	}
	.editor-tab-close {
		display: flex;
		align-items: center;
		justify-content: center;
		flex: none;
		width: 1.25rem;
		height: 1.25rem;
		margin-inline: 0.25rem 0.375rem;
		border-radius: var(--radius-field);
		color: var(--bb-subtle);
		opacity: 0;
		transition:
			opacity 150ms var(--bb-ease),
			background-color 150ms var(--bb-ease);
	}
	.editor-tab.active .editor-tab-close,
	.editor-tab:hover .editor-tab-close,
	.editor-tab-close:focus-visible {
		opacity: 1;
	}
	.editor-tab-close:hover {
		background: var(--color-base-300);
		color: var(--color-base-content);
	}
	@media (hover: none) {
		.editor-tab-close {
			opacity: 1;
		}
	}
</style>
