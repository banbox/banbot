import assert from 'node:assert/strict';
import test, { after, before } from 'node:test';
import { GlobalRegistrator } from '@happy-dom/global-registrator';
import {
	closeOnEscape,
	focusables,
	keepFocusWhenBusy,
	menuKeys,
	noEnterSubmit,
	tabKeys,
	trapFocus
} from './a11y.ts';

before(() => {
	GlobalRegistrator.register();
	// happy-dom has no layout: every element counts as rendered
	window.HTMLElement.prototype.getClientRects = () => [{}];
});
after(() => GlobalRegistrator.unregister());

const wait = (ms = 60) => new Promise((resolve) => setTimeout(resolve, ms));
const key = (target, name, init = {}) => {
	const event = new window.KeyboardEvent('keydown', {
		key: name,
		bubbles: true,
		cancelable: true,
		...init
	});
	target.dispatchEvent(event);
	return event;
};
const mount = (html) => {
	document.body.innerHTML = html;
	return document.body.firstElementChild;
};

test('a layer takes the focus, cycles Tab inside, closes on Esc and returns to its opener', async () => {
	mount(
		'<div><button id="open"></button><div id="layer"><button id="a"></button><button id="b"></button></div></div>'
	);
	const open = document.getElementById('open');
	const layer = document.getElementById('layer');
	open.focus();
	let closed = 0;
	const action = trapFocus(layer, { onEscape: () => closed++ });
	await wait();
	assert.equal(document.activeElement, layer);
	assert.deepEqual(
		focusables(layer).map((el) => el.id),
		['a', 'b']
	);
	key(layer, 'Tab', { shiftKey: true });
	assert.equal(document.activeElement.id, 'b');
	document.getElementById('a').focus();
	key(document.activeElement, 'Tab', { shiftKey: true });
	assert.equal(document.activeElement.id, 'b');
	key(document.activeElement, 'Tab');
	assert.equal(document.activeElement.id, 'a');
	key(document.activeElement, 'Escape');
	assert.equal(closed, 1);
	action.destroy();
	assert.equal(document.activeElement, open);
});

test('a layer that stays in the DOM only traps while active, and leaves Esc to the code editor', async () => {
	mount(
		'<div><button id="open"></button><div id="layer"><div class="cm-content" contenteditable="true" tabindex="0"></div></div></div>'
	);
	const open = document.getElementById('open');
	const layer = document.getElementById('layer');
	open.focus();
	let closed = 0;
	const action = trapFocus(layer, { active: false, onEscape: () => closed++ });
	key(document.body, 'Escape');
	assert.equal(closed, 0);
	action.update({ active: true, onEscape: () => closed++ });
	await wait();
	key(layer.firstElementChild, 'Escape');
	assert.equal(closed, 0);
	key(layer, 'Escape');
	assert.equal(closed, 1);
	action.update({ active: false });
	assert.equal(document.activeElement, open);
	action.destroy();
});

test('tabs: arrows, Home and End select, and only the selected tab is in the Tab order', async () => {
	const list = mount(
		'<div role="tablist"><button role="tab" aria-selected="true">1</button><button role="tab">2</button><button role="tab">3</button></div>'
	);
	const tabs = [...list.children];
	for (const tab of tabs)
		tab.addEventListener('click', () => {
			for (const other of tabs) other.setAttribute('aria-selected', String(other === tab));
		});
	const action = tabKeys(list);
	assert.deepEqual(
		tabs.map((tab) => tab.tabIndex),
		[0, -1, -1]
	);
	key(tabs[0], 'ArrowLeft');
	await wait();
	assert.equal(document.activeElement, tabs[2]);
	assert.equal(tabs[2].getAttribute('aria-selected'), 'true');
	assert.deepEqual(
		tabs.map((tab) => tab.tabIndex),
		[-1, -1, 0]
	);
	key(tabs[2], 'Home');
	assert.equal(document.activeElement, tabs[0]);
	key(tabs[0], 'ArrowRight');
	assert.equal(document.activeElement, tabs[1]);
	action.destroy();
});

test('menus focus the first item, move with arrows and give the focus back on Esc', async () => {
	mount(
		'<div><button id="open"></button><div role="menu"><div role="menuitem" tabindex="-1">a</div><div role="menuitem" tabindex="-1">b</div></div></div>'
	);
	const open = document.getElementById('open');
	const menu = document.querySelector('[role=menu]');
	open.focus();
	let closed = 0;
	const action = menuKeys(menu, () => closed++);
	await wait();
	assert.equal(document.activeElement.textContent, 'a');
	key(document.activeElement, 'ArrowUp');
	assert.equal(document.activeElement.textContent, 'b');
	key(document.activeElement, 'Escape');
	assert.equal(closed, 1);
	assert.equal(document.activeElement, open);
	action.destroy();
});

test('Esc closes a dropdown and Enter in a guarded field submits nothing', () => {
	const details = mount('<details open><summary>s</summary><input /></details>');
	closeOnEscape(details);
	const input = details.querySelector('input');
	noEnterSubmit(input);
	assert.equal(key(input, 'Enter').defaultPrevented, true);
	key(input, 'Escape');
	assert.equal(details.open, false);
	assert.equal(document.activeElement, details.querySelector('summary'));
});

test('a button that was disabled while busy gets the focus back, unless the user moved on', async () => {
	mount('<div><button id="a"></button><button id="b"></button></div>');
	const [a, b] = document.querySelectorAll('button');
	const stop = keepFocusWhenBusy(document.body);
	a.focus();
	a.disabled = true;
	a.blur();
	await wait();
	a.disabled = false;
	await wait();
	assert.equal(document.activeElement, a);
	a.disabled = true;
	a.blur();
	b.focus();
	await wait();
	a.disabled = false;
	await wait();
	assert.equal(document.activeElement, b);
	stop();
});
