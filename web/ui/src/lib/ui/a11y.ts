/**
 * 键盘与焦点的共享行为（Svelte action）。
 *   use:trapFocus={{ onEscape }}           弹层：焦点移入、Tab 循环、Esc 关闭、关闭后还给触发元素
 *   use:trapFocus={{ active, onEscape }}   常驻 DOM 的弹层（daisyUI drawer），由 active 开关
 *   use:tabKeys                            role="tablist"：方向键/Home/End 切换，选中项进 Tab 序列
 *   use:closeOnEscape                      原生 <details> 下拉：Esc 收起并把焦点还给 summary
 *   use:escapeCancels={cancel}             行内表单：Esc 取消（焦点归还由 cancel 负责）
 *   use:toastFocus                         toast 容器：关掉带焦点的一条后焦点不掉到 body
 */

const focusableSelector =
	'a[href], button:not([disabled]), input:not([disabled]):not([type="hidden"]), select:not([disabled]), textarea:not([disabled]), summary, [tabindex]:not([tabindex="-1"])';

const focusableTags = 'a[href], button, input, select, textarea, summary';

export function focusables(node: HTMLElement): HTMLElement[] {
	return [...node.querySelectorAll<HTMLElement>(focusableSelector)].filter(
		(el) => !el.closest('[inert], [hidden]') && el.getClientRects().length > 0
	);
}

export interface TrapOptions {
	/** 省略表示挂载即启用 */
	active?: boolean;
	onEscape?: () => void;
}

export function trapFocus(node: HTMLElement, options: TrapOptions = {}) {
	let current = options;
	let active = false;
	let opener: HTMLElement | null = null;

	function onKey(event: KeyboardEvent) {
		// 更上层的确认弹窗自己处理按键
		if (!active || event.defaultPrevented || document.querySelector('.modal.modal-open')) return;
		if (event.key === 'Escape') {
			// 可编辑代码框里的 Esc 是「下一个 Tab 移出编辑器」，不关弹层
			if ((event.target as Element | null)?.closest?.('.cm-content[contenteditable="true"]'))
				return;
			if (event.isComposing || !current.onEscape) return;
			event.preventDefault();
			current.onEscape();
			return;
		}
		if (event.key !== 'Tab') return;
		const items = focusables(node);
		if (!items.length) {
			event.preventDefault();
			node.focus();
			return;
		}
		const first = items[0];
		const last = items[items.length - 1];
		const at = document.activeElement;
		if (!node.contains(at)) {
			event.preventDefault();
			first.focus();
		} else if (event.shiftKey && (at === first || at === node)) {
			event.preventDefault();
			last.focus();
		} else if (!event.shiftKey && at === last) {
			event.preventDefault();
			first.focus();
		}
	}

	function activate() {
		active = true;
		opener = document.activeElement instanceof HTMLElement ? document.activeElement : null;
		if (!node.hasAttribute('tabindex')) node.tabIndex = -1;
		// 进场过渡中的元素还不能聚焦，下一帧再移入
		setTimeout(() => {
			if (!active || node.contains(document.activeElement)) return;
			(node.querySelector<HTMLElement>('[data-autofocus]') ?? node).focus({ preventScroll: true });
		}, 30);
	}

	function deactivate() {
		if (!active) return;
		active = false;
		const at = document.activeElement;
		if (opener?.isConnected && (!at || at === document.body || node.contains(at)))
			opener.focus({ preventScroll: true });
	}

	window.addEventListener('keydown', onKey);
	if (current.active ?? true) activate();

	return {
		update(next: TrapOptions = {}) {
			current = next;
			if ((next.active ?? true) === active) return;
			if (active) deactivate();
			else activate();
		},
		destroy() {
			deactivate();
			window.removeEventListener('keydown', onKey);
		}
	};
}

export function tabKeys(node: HTMLElement) {
	const tabs = () =>
		[...node.querySelectorAll<HTMLElement>('[role="tab"]')].filter(
			(tab) => !(tab as HTMLButtonElement).disabled
		);
	const selected = (tab: HTMLElement) => tab.getAttribute('aria-selected') === 'true';

	function rove() {
		const all = tabs();
		const current = all.find(selected) ?? all[0];
		for (const tab of all) tab.tabIndex = tab === current ? 0 : -1;
	}

	function onKey(event: KeyboardEvent) {
		const all = tabs();
		const at = all.indexOf(event.target as HTMLElement);
		if (at < 0) return;
		const next =
			event.key === 'ArrowRight'
				? (at + 1) % all.length
				: event.key === 'ArrowLeft'
					? (at - 1 + all.length) % all.length
					: event.key === 'Home'
						? 0
						: event.key === 'End'
							? all.length - 1
							: -1;
		if (next < 0) return;
		event.preventDefault();
		all[next].focus();
		all[next].click();
	}

	node.addEventListener('keydown', onKey);
	const observer = new MutationObserver(rove);
	observer.observe(node, {
		subtree: true,
		childList: true,
		attributes: true,
		attributeFilter: ['aria-selected', 'disabled']
	});
	rove();
	return {
		destroy() {
			observer.disconnect();
			node.removeEventListener('keydown', onKey);
		}
	};
}

export function closeOnEscape(node: HTMLDetailsElement) {
	function onKey(event: KeyboardEvent) {
		if (event.key !== 'Escape' || !node.open) return;
		event.preventDefault();
		event.stopPropagation();
		node.open = false;
		node.querySelector('summary')?.focus();
	}
	node.addEventListener('keydown', onKey);
	return {
		destroy() {
			node.removeEventListener('keydown', onKey);
		}
	};
}

/** 挂载即聚焦：放在确认框的「取消」上，回车不会落到危险操作 */
export function focusOnMount(node: HTMLElement) {
	// 等弹窗自己的焦点处理之后
	const timer = setTimeout(() => node.focus({ preventScroll: true }), 30);
	return { destroy: () => clearTimeout(timer) };
}

/** 输入框里的回车不提交表单：危险操作要先 Tab 到按钮上再按 */
export function noEnterSubmit(node: HTMLInputElement) {
	function onKey(event: KeyboardEvent) {
		if (event.key === 'Enter') event.preventDefault();
	}
	node.addEventListener('keydown', onKey);
	return { destroy: () => node.removeEventListener('keydown', onKey) };
}

/**
 * 异步操作期间按钮被 disabled 会把焦点丢到 body；恢复可用后还给它（用户已移到别处则不动）。
 * 根布局挂一次即可覆盖所有按钮。
 */
export function keepFocusWhenBusy(root: HTMLElement = document.body) {
	let last: HTMLElement | null = null;
	const onFocus = (event: FocusEvent) => {
		last = event.target as HTMLElement;
	};
	// 点到别处也算离开
	const onPointer = (event: Event) => {
		if (last && !last.contains(event.target as Node)) last = null;
	};
	root.addEventListener('focusin', onFocus);
	root.addEventListener('pointerdown', onPointer);
	const observer = new MutationObserver((records) => {
		for (const record of records) {
			const node = record.target as HTMLButtonElement;
			if (node !== last || node.disabled) continue;
			const at = document.activeElement;
			if (node.isConnected && (!at || at === document.body || at === node))
				node.focus({ preventScroll: true });
		}
	});
	observer.observe(root, { subtree: true, attributes: true, attributeFilter: ['disabled'] });
	return () => {
		observer.disconnect();
		root.removeEventListener('focusin', onFocus);
		root.removeEventListener('pointerdown', onPointer);
	};
}

/** role="menu"：打开时聚焦首项，上下键移动，回车/空格选择，Esc/Tab 关闭并还给触发元素 */
export function menuKeys(node: HTMLElement, close: () => void) {
	const opener = document.activeElement instanceof HTMLElement ? document.activeElement : null;
	const items = () => [...node.querySelectorAll<HTMLElement>('[role="menuitem"]')];
	const timer = setTimeout(() => items()[0]?.focus(), 0);
	function onKey(event: KeyboardEvent) {
		const all = items();
		const at = all.indexOf(document.activeElement as HTMLElement);
		const move = { ArrowDown: at + 1, ArrowUp: at - 1, Home: 0, End: all.length - 1 }[event.key];
		if (move !== undefined) all[(move + all.length) % all.length]?.focus();
		else if (event.key === 'Enter' || event.key === ' ') all[at]?.click();
		else if (event.key === 'Escape' || event.key === 'Tab') {
			close();
			opener?.focus();
		} else return;
		event.preventDefault();
		event.stopPropagation();
	}
	node.addEventListener('keydown', onKey);
	return {
		destroy() {
			clearTimeout(timer);
			node.removeEventListener('keydown', onKey);
		}
	};
}

export function escapeCancels(node: HTMLElement, cancel: () => void) {
	function onKey(event: KeyboardEvent) {
		if (event.key !== 'Escape' || event.isComposing || event.defaultPrevented) return;
		event.preventDefault();
		event.stopPropagation();
		cancel();
	}
	node.addEventListener('keydown', onKey);
	return { destroy: () => node.removeEventListener('keydown', onKey) };
}

/** 焦点所在的 toast 被移除后：给下一条的按钮，否则回到进入 toast 区之前的元素 */
export function toastFocus(node: HTMLElement) {
	let before: HTMLElement | null = null;
	let held: HTMLElement | null = null;
	let index = -1;

	function onIn(event: FocusEvent) {
		const from = event.relatedTarget as HTMLElement | null;
		if (from && !node.contains(from)) before = from;
		held = event.target as HTMLElement;
		index = [...node.children].findIndex((child) => child.contains(held));
	}
	function onOut(event: FocusEvent) {
		const to = event.relatedTarget as HTMLElement | null;
		if (to && !node.contains(to)) held = null;
		// 没有去处：元素还在就是用户自己移开了，被移除则留给下面处理
		else if (!to)
			queueMicrotask(() => {
				if (held?.isConnected && document.activeElement !== held) held = null;
			});
	}
	const observer = new MutationObserver(() => {
		if (!held) return;
		if (held.isConnected) {
			index = [...node.children].findIndex((child) => child.contains(held));
			return;
		}
		held = null;
		const at = document.activeElement;
		if (at && at !== document.body) return;
		const buttons = [...node.children].map((child) => child.querySelector<HTMLElement>('button'));
		const target =
			buttons[index] ?? (before?.isConnected ? before : buttons.filter(Boolean).at(-1));
		target?.focus({ preventScroll: true });
	});

	node.addEventListener('focusin', onIn);
	node.addEventListener('focusout', onOut);
	observer.observe(node, { childList: true, subtree: true });
	return {
		destroy() {
			observer.disconnect();
			node.removeEventListener('focusin', onIn);
			node.removeEventListener('focusout', onOut);
		}
	};
}

const scrollName = (node: HTMLElement, fallback: string) => {
	const heading = node
		.closest('section, details, [role="dialog"], aside')
		?.querySelector('h1, h2, h3, h4, summary');
	// 逐个子节点拼接，标题后的计数徽标不会和文字粘在一起
	const title = Array.from(heading?.childNodes ?? [], (child) => child.textContent)
		.join(' ')
		.replace(/\s+/g, ' ')
		.trim();
	return title ? `${fallback}: ${title.slice(0, 80)}` : fallback;
};

/**
 * 出现滚动条、内部又没有可聚焦控件的区域，进 Tab 序列并命名，键盘才能滚动（Chrome 之外不会自动聚焦）。
 * 不再溢出时撤掉。根布局挂一次覆盖全部页面；内容持续变化时最多每 `delay` 毫秒扫一遍。
 */
export function keepScrollersFocusable(
	label: string,
	root: HTMLElement = document.body,
	delay = 500
) {
	const added = new Map<HTMLElement, string[]>();
	let timer: ReturnType<typeof setTimeout> | undefined;

	const scrolls = (node: HTMLElement) => {
		const x = node.scrollWidth > node.clientWidth + 1;
		const y = node.scrollHeight > node.clientHeight + 1;
		if (!x && !y) return false;
		const style = getComputedStyle(node);
		const can = (value: string) => value === 'auto' || value === 'scroll';
		return (x && can(style.overflowX)) || (y && can(style.overflowY));
	};
	function release(node: HTMLElement) {
		for (const name of added.get(node) ?? []) node.removeAttribute(name);
		added.delete(node);
	}
	function scan() {
		timer = undefined;
		for (const node of added.keys()) if (!node.isConnected) added.delete(node);
		for (const node of root.querySelectorAll<HTMLElement>('*')) {
			const mine = added.has(node);
			// 代码编辑器自己管理键盘
			if (!mine && (node.hasAttribute('tabindex') || node.closest('.cm-editor'))) continue;
			const wanted = scrolls(node) && !node.matches(focusableTags) && !focusables(node).length;
			if (!wanted) {
				if (mine && node !== document.activeElement) release(node);
				continue;
			}
			if (mine) continue;
			const names = ['tabindex'];
			node.tabIndex = 0;
			if (!node.hasAttribute('aria-label') && !node.hasAttribute('aria-labelledby')) {
				node.setAttribute('aria-label', scrollName(node, label));
				names.push('aria-label');
			}
			if (!node.hasAttribute('role') && node.matches('div, pre, p, span')) {
				node.setAttribute('role', 'group');
				names.push('role');
			}
			added.set(node, names);
		}
	}
	const schedule = () => {
		timer ??= setTimeout(scan, delay);
	};

	const observer = new MutationObserver(schedule);
	observer.observe(root, {
		subtree: true,
		childList: true,
		characterData: true,
		attributes: true,
		attributeFilter: ['class', 'style', 'open', 'hidden']
	});
	window.addEventListener('resize', schedule);
	schedule();
	return () => {
		observer.disconnect();
		window.removeEventListener('resize', schedule);
		clearTimeout(timer);
		for (const node of [...added.keys()]) release(node);
	};
}
