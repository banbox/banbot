import assert from 'node:assert/strict';
import test from 'node:test';
import { pollWhileVisible } from './visible-poll.ts';

const fakeDoc = () => {
	const doc = new EventTarget();
	doc.hidden = false;
	doc.show = (visible) => {
		doc.hidden = !visible;
		doc.dispatchEvent(new Event('visibilitychange'));
	};
	return doc;
};

test('polls while the tab is visible and stops while it is hidden', (t) => {
	t.mock.timers.enable({ apis: ['setInterval'] });
	const doc = fakeDoc();
	let runs = 0;
	const stop = pollWhileVisible(() => runs++, 100, doc);
	assert.equal(runs, 1);
	t.mock.timers.tick(200);
	assert.equal(runs, 3);
	doc.show(false);
	t.mock.timers.tick(1000);
	assert.equal(runs, 3);
	doc.show(true);
	assert.equal(runs, 4);
	t.mock.timers.tick(100);
	assert.equal(runs, 5);
	stop();
	doc.show(false);
	doc.show(true);
	t.mock.timers.tick(1000);
	assert.equal(runs, 5);
});

test('a tab opened in the background waits until it is shown', (t) => {
	t.mock.timers.enable({ apis: ['setInterval'] });
	const doc = fakeDoc();
	doc.hidden = true;
	let runs = 0;
	const stop = pollWhileVisible(() => runs++, 100, doc);
	t.mock.timers.tick(500);
	assert.equal(runs, 0);
	doc.show(true);
	assert.equal(runs, 1);
	stop();
});
