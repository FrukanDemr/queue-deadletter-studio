const test = require('node:test');
const assert = require('node:assert/strict');
const { classifyCause, parsePayload, retryStatus, normalizeMessage } = require('../server/adapters/common');
const { MessageRefStore } = require('../server/store');

test('classifies retryable and non-retryable failure text', () => {
  assert.equal(classifyCause({ error: 'upstream request timeout' }), 'Timeout / acknowledgement');
  assert.equal(classifyCause({ error: 'HTTP 503 from upstream' }), 'Upstream 5xx response');
  assert.equal(classifyCause({ error: 'authorization denied' }), 'Authorization failure');
  assert.equal(retryStatus('Authorization failure', 1), 'blocked');
  assert.equal(retryStatus('Timeout / acknowledgement', 2), 'retryable');
});

test('parses JSON payloads and safely retains non-JSON payload text', () => {
  assert.deepEqual(parsePayload(Buffer.from('{"error":"timeout"}')), { error: 'timeout' });
  assert.deepEqual(parsePayload('not-json'), { raw: 'not-json' });
});

test('normalization includes broker mapping without changing source text', () => {
  const result = normalizeMessage({ id: 'r:1', broker: 'Redis Streams', topic: 'orders.dlq', payload: { error: 'HTTP 429 rate limit' }, replayTarget: 'orders' });
  assert.equal(result.cause, 'Upstream rate limit');
  assert.equal(result.replayTarget, 'orders');
  assert.equal(result.status, 'retryable');
});

test('short-lived broker references expire and are bounded', () => {
  let now = 100;
  const refs = new MessageRefStore({ ttlMs: 10, maxEntries: 2, now: () => now });
  refs.remember('a', { n: 1 }); refs.remember('b', { n: 2 }); refs.remember('c', { n: 3 });
  assert.equal(refs.get('a'), null);
  assert.deepEqual(refs.get('c'), { n: 3 });
  now += 11;
  assert.equal(refs.get('c'), null);
});
