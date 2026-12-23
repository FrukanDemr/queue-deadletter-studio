const test = require('node:test');
const assert = require('node:assert/strict');
const { EventEmitter } = require('node:events');
const { RabbitAdapter } = require('../server/adapters/rabbitmq');
const { RedisStreamsAdapter } = require('../server/adapters/redis-streams');
const { MessageRefStore } = require('../server/store');

function jsonResponse(body, status = 200) {
  return { ok: status >= 200 && status < 300, status, async json() { return body; } };
}

test('RabbitMQ inspection uses requeue mode and preserves the configured replay mapping', async () => {
  const requests = [];
  const refs = new MessageRefStore();
  const adapter = new RabbitAdapter({
    url: 'amqp://localhost', managementUrl: 'http://localhost:15672', username: 'guest', password: 'guest',
    vhost: '/', dlqQueues: ['orders.dlq'], replayQueueMap: {'orders.dlq':'orders.retry'}
  }, refs, {
    fetchImpl: async (url, options) => {
      requests.push({ url, options });
      if (url.endsWith('/api/overview')) return jsonResponse({});
      return jsonResponse([{
        payload: '{"error":"request timeout","orderId":"ord-1"}', payload_encoding: 'string', routing_key: 'orders',
        properties: { messageId: 'msg-1', headers: {'x-attempts': 3} }
      }]);
    }
  });

  const health = await adapter.health();
  const messages = await adapter.listMessages(10);
  assert.equal(health.connected, true);
  assert.equal(messages.length, 1);
  assert.equal(messages[0].cause, 'Timeout / acknowledgement');
  assert.equal(messages[0].replayTarget, 'orders.retry');
  const inspection = requests.find(({ url }) => url.endsWith('/api/queues/%2F/orders.dlq/get'));
  assert.ok(inspection, 'expected RabbitMQ Management API queue-get request');
  const inspectionOptions = JSON.parse(inspection.options.body);
  assert.equal(inspectionOptions.ackmode, 'ack_requeue_true');
  assert.equal(Object.hasOwn(inspectionOptions, 'truncate'), false, 'inspection must not truncate bytes later used for replay');
  assert.equal(refs.get(messages[0].id).queue, 'orders.dlq');
});

test('Redis Streams uses XREVRANGE and replay adds a new copy to the mapped stream', async () => {
  const calls = [];
  const refs = new MessageRefStore();
  const clientFactory = () => {
    const client = new EventEmitter();
    client.isOpen = false;
    client.connect = async () => { client.isOpen = true; };
    client.quit = async () => { client.isOpen = false; };
    client.xRevRange = async (...args) => {
      calls.push(['xRevRange', ...args]);
      return [{ id: '1730000000000-0', message: { payload: '{"error":"timeout","orderId":"ord-2"}', attempts: '2', key: 'ord-2' } }];
    };
    client.xAdd = async (...args) => { calls.push(['xAdd', ...args]); return '1730000000100-0'; };
    client.ping = async () => 'PONG';
    return client;
  };
  const adapter = new RedisStreamsAdapter({
    url: 'redis://localhost:6379', dlqStreams: ['orders.dlq'], replayStreamMap: {'orders.dlq':'orders.retry'}
  }, refs, { clientFactory });

  const messages = await adapter.listMessages(7);
  assert.equal(messages.length, 1);
  assert.equal(messages[0].cause, 'Timeout / acknowledgement');
  assert.equal(messages[0].replayTarget, 'orders.retry');
  assert.deepEqual(calls[0], ['xRevRange', 'orders.dlq', '+', '-', { COUNT: 7 }]);

  const result = await adapter.replay([{ id: messages[0].id, ref: refs.get(messages[0].id) }], 'test-request-0001');
  assert.deepEqual(result, [{ id: messages[0].id, ok: true, target: 'orders.retry', targetId: '1730000000100-0' }]);
  const add = calls.find(call => call[0] === 'xAdd');
  assert.equal(add[1], 'orders.retry');
  assert.equal(add[2], '*');
  assert.equal(add[3]._replayedFrom, 'orders.dlq');
  assert.equal(add[3]._replayedFromId, '1730000000000-0');
  assert.equal(add[3]._queueDoctorReplayId, 'test-request-0001');
});

test('Redis Streams refuses an unmapped replay without writing', async () => {
  const calls = [];
  const clientFactory = () => {
    const client = new EventEmitter(); client.isOpen = false;
    client.connect = async () => { client.isOpen = true; };
    client.quit = async () => { client.isOpen = false; };
    client.xAdd = async (...args) => { calls.push(args); return '1-0'; };
    return client;
  };
  const adapter = new RedisStreamsAdapter({ url: 'redis://localhost', dlqStreams: ['unmapped.dlq'], replayStreamMap: {} }, new MessageRefStore(), { clientFactory });
  const result = await adapter.replay([{ id: 'redis:unmapped.dlq:1-0', ref: { stream: 'unmapped.dlq', entryId: '1-0', fields: {} } }], 'test-request-0002');
  assert.equal(result[0].ok, false);
  assert.match(result[0].error, /No replay stream mapping/);
  assert.equal(calls.length, 0);
});

test('Redis Streams never treats message sourceStream as a replay destination', async () => {
  const calls = [];
  const refs = new MessageRefStore();
  const clientFactory = () => {
    const client = new EventEmitter(); client.isOpen = false;
    client.connect = async () => { client.isOpen = true; };
    client.quit = async () => { client.isOpen = false; };
    client.xRevRange = async () => [{ id: '1730000000000-0', message: { payload: 'hello', sourceStream: 'attacker-controlled' } }];
    client.xAdd = async (...args) => { calls.push(args); return '1-0'; };
    return client;
  };
  const adapter = new RedisStreamsAdapter({ url: 'redis://localhost', dlqStreams: ['unmapped.dlq'], replayStreamMap: {} }, refs, { clientFactory });
  const [message] = await adapter.listMessages(1);
  assert.equal(message.replayTarget, '');
  const result = await adapter.replay([{ id: message.id, ref: refs.get(message.id) }], 'test-request-0003');
  assert.equal(result[0].ok, false);
  assert.equal(calls.length, 0);
});
