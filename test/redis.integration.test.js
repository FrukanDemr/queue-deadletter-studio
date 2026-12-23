const test = require('node:test');
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { createClient } = require('redis');
const { RedisStreamsAdapter } = require('../server/adapters/redis-streams');
const { MessageRefStore } = require('../server/store');

const url = process.env.REDIS_TEST_URL;
test('real Redis Streams read and copy replay leaves the source entry intact', { skip: !url && 'Set REDIS_TEST_URL to run the real Redis integration test' }, async () => {
  const prefix = `qds-integration-${randomUUID()}`;
  const source = `${prefix}.dlq`;
  const target = `${prefix}.retry`;
  const client = createClient({ url, socket: { reconnectStrategy: false } });
  client.on('error', () => {});
  await client.connect();
  try {
    const sourceId = await client.xAdd(source, '*', { payload: JSON.stringify({ error: 'provider timeout', email: 'sample@example.com' }), attempts: '2' });
    const refs = new MessageRefStore();
    const adapter = new RedisStreamsAdapter({ url, dlqStreams: [source], replayStreamMap: { [source]: target } }, refs);
    const health = await adapter.health();
    assert.equal(health.connected, true);
    const messages = await adapter.listMessages(10);
    assert.equal(messages.length, 1);
    assert.equal(messages[0].replayTarget, target);
    const results = await adapter.replay([{ id: messages[0].id, ref: refs.get(messages[0].id) }], 'integration-test-0001');
    assert.equal(results[0].ok, true);
    assert.equal(await client.xLen(source), 1);
    assert.equal(await client.xLen(target), 1);
    const replay = await client.xRange(target, '-', '+');
    assert.equal(replay[0].message._replayedFromId, sourceId);
    assert.equal(replay[0].message.payload, JSON.stringify({ error: 'provider timeout', email: 'sample@example.com' }));
  } finally {
    await client.del([source, target]);
    await client.quit();
  }
});
