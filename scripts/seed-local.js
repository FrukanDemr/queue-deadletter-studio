const { config } = require('../server/config');
const { Kafka } = require('kafkajs');
const amqp = require('amqplib');
const { createClient } = require('redis');
const { randomUUID } = require('node:crypto');

async function seedKafka() {
  const topics = config.kafka.dlqTopics;
  if (!config.kafka.brokers.length || !topics.length) return 'Kafka: not configured';
  const kafka = new Kafka({ clientId: `${config.kafka.clientId}-seed`, brokers: config.kafka.brokers, ssl: config.kafka.ssl });
  const admin = kafka.admin();
  const producer = kafka.producer();
  try {
    await admin.connect();
    const existing = await admin.listTopics();
    const targets = topics.flatMap((topic) => [topic, config.kafka.replayTopicMap[topic]].filter(Boolean));
    await admin.createTopics({ waitForLeaders: true, topics: [...new Set(targets.filter((topic) => !existing.includes(topic)))].map((topic) => ({ topic, numPartitions: 1, replicationFactor: 1 })) });
    await producer.connect();
    const topic = topics[0];
    await producer.send({ topic, acks: -1, messages: [{
      key: `order-${randomUUID().slice(0, 8)}`,
      value: JSON.stringify({ orderId: 'demo-order-1042', customerEmail: 'sample@example.com', error: 'schema validation failed: expected currencyCode', attempts: 2, createdAt: new Date().toISOString() }),
      headers: { 'x-attempts': '2', 'x-trace-id': `seed-${randomUUID().slice(0, 8)}` }
    }] });
    return `Kafka: seeded ${topic}`;
  } finally {
    await producer.disconnect().catch(() => {});
    await admin.disconnect().catch(() => {});
  }
}

async function seedRabbit() {
  const source = config.rabbit.dlqQueues[0];
  if (!config.rabbit.url || !source) return 'RabbitMQ: not configured';
  const target = config.rabbit.replayQueueMap[source];
  const connection = await amqp.connect(config.rabbit.url);
  try {
    const channel = await connection.createConfirmChannel();
    await channel.assertQueue(source, { durable: true });
    if (target) await channel.assertQueue(target, { durable: true });
    channel.sendToQueue(source, Buffer.from(JSON.stringify({ paymentId: 'demo-payment-2048', email: 'sample@example.com', error: 'upstream timeout while authorizing', attempts: 3 })), {
      persistent: true,
      contentType: 'application/json',
      messageId: `seed-${randomUUID()}`,
      headers: { 'x-attempts': 3, 'x-trace-id': `seed-${randomUUID().slice(0, 8)}` }
    });
    await channel.waitForConfirms();
    await channel.close();
    return `RabbitMQ: seeded ${source}`;
  } finally { await connection.close().catch(() => {}); }
}

async function seedRedis() {
  const source = config.redis.dlqStreams[0];
  if (!config.redis.url || !source) return 'Redis Streams: not configured';
  const target = config.redis.replayStreamMap[source];
  const client = createClient({ url: config.redis.url });
  client.on('error', () => {});
  try {
    await client.connect();
    await client.xAdd(source, '*', {
      payload: JSON.stringify({ notificationId: 'demo-notification-3096', email: 'sample@example.com', error: 'provider rate limit 429', attempts: '2' }),
      attempts: '2', traceId: `seed-${randomUUID().slice(0, 8)}`,
      ...(target ? { sourceStream: target } : {})
    });
    return `Redis Streams: seeded ${source}`;
  } finally { if (client.isOpen) await client.quit().catch(() => {}); }
}

(async () => {
  const results = await Promise.allSettled([seedKafka(), seedRabbit(), seedRedis()]);
  let failed = false;
  results.forEach((result, index) => {
    const name = ['Kafka', 'RabbitMQ', 'Redis Streams'][index];
    if (result.status === 'fulfilled') console.log(result.value);
    else { failed = true; console.error(`${name}: seed failed (${result.reason?.message || 'connection error'})`); }
  });
  if (failed) process.exitCode = 1;
})();
