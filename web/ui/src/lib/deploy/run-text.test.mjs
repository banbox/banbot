import assert from 'node:assert/strict';
import { readdirSync, readFileSync } from 'node:fs';
import test from 'node:test';
import { localizeRunText, RUN_SENTENCES } from './run-text.ts';

const dir = new URL('../../../../workspace/deploy/', import.meta.url);
const source = readdirSync(dir)
	.filter((name) => name.endsWith('.go') && !name.endsWith('_test.go'))
	.map((name) => readFileSync(new URL(name, dir), 'utf8'))
	.join('\n');

test('every listed sentence is one the deployment manager writes', () => {
	for (const [sentence] of RUN_SENTENCES) assert.ok(source.includes(`${sentence}"`), sentence);
});

test('composed logs are translated and unknown text is kept', () => {
	const say = (key, args) => `<${key}${args ? ':' + args.code : ''}>`;
	assert.equal(
		localizeRunText('Deployment failed. Exit code 2. Database connection failed. extra', say),
		'<deploy_log_failed> <deploy_log_exit_code:2> <deploy_log_db> extra'
	);
	assert.equal(localizeRunText('something else', say), 'something else');
});
