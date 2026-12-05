import assert from 'node:assert/strict';
import test from 'node:test';
import { currentFactorDraft, factorChanges } from './factorParams.ts';

const policy = {
  index: 2,
  name: 'example',
  definition: {
    id: 'factor:example',
    name: 'example',
    parameters: [
      { name: 'window', type: 'integer', minimum: 1, maximum: 40, default: 10 },
      { name: 'threshold', type: 'number', minimum: 0, default: 0 },
      { name: 'invert', type: 'boolean' },
      { name: 'label', type: 'string', default: 'default' },
      { name: 'mode', type: 'string', choices: ['a', 'b'] },
      { name: 'unused', type: 'boolean' },
      { name: 'unchanged', type: 'integer', default: 5 }
    ]
  },
  values: { window: 12, label: 'existing' }
};

test('factor updates send only edited and changed typed parameters', () => {
  const fields = new FormData();
  fields.set('window', '18');
  fields.set('threshold', '0.25');
  fields.set('label', '');
  fields.set('mode', 'b');
  fields.set('unchanged', '5');
  assert.deepEqual(factorChanges(policy, fields, new Set([...fields.keys(), 'invert'])), {
    window: 18, threshold: 0.25, invert: false, label: '', mode: 'b'
  });
  assert.deepEqual(factorChanges(policy, fields), {});
});

test('factor inputs reject invalid bounds, precision, blank numeric overrides, and unknown choices', () => {
  for (const [name, value] of [
    ['window', '12.5'], ['window', '0'], ['window', '41'], ['window', ''],
    ['threshold', 'Infinity'], ['threshold', '-0.1'], ['mode', 'c']
  ]) {
    const fields = new FormData();
    fields.set(name, value);
    assert.equal(factorChanges(policy, fields, new Set([name])), null);
  }
  const fields = new FormData();
  fields.set('window', '9007199254740992');
  const unbounded = {
    ...policy,
    definition: { ...policy.definition, parameters: [{ name: 'window', type: 'integer' }] }
  };
  assert.equal(factorChanges(unbounded, fields, new Set(['window'])), null);
});

test('source-event decisions can be turned off and the optional source overrides removed together', () => {
  const sourcePolicy = {
    ...policy,
    definition: {
      ...policy.definition,
      parameters: [
        { name: 'source_event_decisions', type: 'boolean', default: false },
        { name: 'decision_source', type: 'string' },
        { name: 'decision_timeframe', type: 'string', choices: ['1h', '4h'] },
        { name: 'unset', type: 'string' }
      ]
    },
    values: { source_event_decisions: true, decision_source: 'kline', decision_timeframe: '1h' }
  };
  const fields = new FormData();
  fields.set('decision_source', '');
  fields.set('decision_timeframe', '');
  fields.set('unset', '');
  assert.deepEqual(factorChanges(sourcePolicy, fields, new Set([...fields.keys(), 'source_event_decisions'])), {
    source_event_decisions: false, decision_source: null, decision_timeframe: null
  });
});

test('only matching drafts can update a known config and YAML is returned verbatim', () => {
  const data = { path: '@config.yml', policies: [policy], config: 'time_start: 2025-01-01T00:00:00+08:00\n' };
  const paths = ['@config.yml', '@config.local.yml'];
  assert.equal(currentFactorDraft(data, 3, 3, paths, true)?.config, data.config);
  assert.equal(currentFactorDraft(data, 3, 4, paths, true), null);
  assert.equal(currentFactorDraft({ ...data, path: '@config.local.yml' }, 3, 3, paths, true)?.config, data.config);
  assert.equal(currentFactorDraft({ ...data, path: '@unrelated.yml' }, 3, 3, paths, true), null);
  assert.equal(currentFactorDraft({ ...data, config: undefined }, 3, 3, paths, true), null);
  assert.deepEqual(currentFactorDraft({ path: '@config.yml', policies: [] }, 3, 3, paths)?.policies, []);
});
