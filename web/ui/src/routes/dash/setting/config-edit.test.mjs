import assert from 'node:assert/strict';
import test from 'node:test';
import { configAccountIdentity, configChanges, discardConfigPreview } from './config-edit.ts';

test('configuration preview sends only changed allowlisted values', () => {
  const base = { display_timezone: 'UTC', show_lang_code: 'zh-CN' };
  assert.deepEqual(configChanges({ ...base, display_timezone: ' UTC ' }, base), {});
  assert.deepEqual(
    configChanges({ ...base, show_lang_code: 'en-US', password: 'secret' }, base),
    { show_lang_code: 'en-US' }
  );
});

test('bot, account and login changes invalidate a local preview', () => {
  const account = { url: 'http://localhost:8000', account: 'a', token: 'original' };
  for (const update of [{ url: 'http://localhost:8001' }, { account: 'b' }, { token: 'rotated' }]) {
    assert.notEqual(configAccountIdentity({ ...account, ...update }), configAccountIdentity(account));
  }
});

test('stale and unauthorized previews are cleared while uncertain writes can retry', () => {
  for (const code of [400, 401, 403, 409]) assert.equal(discardConfigPreview(code), true);
  for (const code of [429, 500, 503]) assert.equal(discardConfigPreview(code), false);
});
