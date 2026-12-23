const test = require('node:test');
const assert = require('node:assert/strict');
const request = require('supertest');
const { createApp } = require('../server/app');
const { MessageRefStore, ReplayRequestStore } = require('../server/store');

function fixture() {
  const refs = new MessageRefStore();
  const replayRequests = new ReplayRequestStore();
  const jobs = [];
  const message = { id: 'redis:demo.dlq:1-0', broker: 'Redis Streams', topic: 'demo.dlq', cause: 'Timeout / acknowledgement', status: 'retryable', payload: { error: 'timeout' } };
  refs.remember(message.id, { broker: 'Redis Streams', stream: 'demo.dlq', fields: { payload: '{"error":"timeout"}' }, replayTarget: 'demo' });
  let replayCalls = 0;
  const adapters = [{
    name: 'Redis Streams', configured: true,
    async health() { return { broker: 'Redis Streams', configured: true, connected: true, targets: 1 }; },
    async listMessages() { return [message]; },
    async replay(entries, requestId) { replayCalls++; return entries.map((entry) => ({ id: entry.id, ok: true, target: 'demo', requestId })); }
  }];
  const app = createApp({ config: { maxMessages: 100 }, adapters, refs, replayRequests, jobs });
  return { app, message, jobs, replayCalls: () => replayCalls };
}

test('health shows only configured local connectors', async () => {
  const { app } = fixture();
  const response = await request(app).get('/api/health').expect(200);
  assert.equal(response.body.mode, 'live');
  assert.equal(response.body.brokers[0].broker, 'Redis Streams');
  assert.equal(response.body.brokers[0].connected, true);
});

test('message route returns adapter data and bounded broker status', async () => {
  const { app } = fixture();
  const response = await request(app).get('/api/messages?limit=15').expect(200);
  assert.equal(response.body.mode, 'live');
  assert.equal(response.body.messages[0].id, 'redis:demo.dlq:1-0');
  assert.equal(response.body.brokers[0].count, 1);
});

test('static serving exposes UI assets but not backend source or package metadata', async () => {
  const { app } = fixture();
  await request(app).get('/').expect(200).expect('Content-Type', /html/);
  await request(app).get('/app.js').expect(200);
  await request(app).get('/server/app.js').expect(404);
  await request(app).get('/package.json').expect(404);
});

test('replay route sends selected references once per idempotency key', async () => {
  const { app, message, jobs, replayCalls } = fixture();
  const body = { requestId: 'qds-test-0001', ids: [message.id] };
  const first = await request(app).post('/api/replay').send(body).expect(200);
  const duplicate = await request(app).post('/api/replay').send(body).expect(200);
  assert.equal(first.body.job.succeeded, 1);
  assert.equal(duplicate.body.job.succeeded, 1);
  assert.equal(replayCalls(), 1);
  assert.equal(jobs.length, 1);
});

test('replay refuses stale or unknown message IDs', async () => {
  const { app } = fixture();
  await request(app).post('/api/replay').send({ requestId: 'qds-test-0002', ids: ['unknown'] }).expect(409);
});
