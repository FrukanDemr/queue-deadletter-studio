const { Kafka, logLevel } = require('kafkajs');
const { normalizeMessage, parsePayload, asText } = require('./common');
const { randomUUID } = require('node:crypto');

class KafkaAdapter {
  constructor(config, refs) {
    this.config = config;
    this.refs = refs;
    this.name = 'Kafka';
    this.configured = config.brokers.length > 0 && config.dlqTopics.length > 0;
    this.kafka = null;
    if (config.brokers.length) {
      const sasl = config.saslMechanism && config.saslUsername
        ? { mechanism: config.saslMechanism, username: config.saslUsername, password: config.saslPassword }
        : undefined;
      this.kafka = new Kafka({
        clientId: config.clientId,
        brokers: config.brokers,
        ssl: config.ssl,
        ...(sasl ? { sasl } : {}),
        logLevel: logLevel.NOTHING,
        connectionTimeout: 5000,
        requestTimeout: 10000,
        retry: { retries: 1, initialRetryTime: 150 }
      });
    }
  }

  async health() {
    if (!this.configured) return { broker: this.name, configured: false, connected: false, targets: this.config.dlqTopics.length };
    const admin = this.kafka.admin();
    try {
      await admin.connect();
      await admin.describeCluster();
      return { broker: this.name, configured: true, connected: true, targets: this.config.dlqTopics.length };
    } catch {
      return { broker: this.name, configured: true, connected: false, targets: this.config.dlqTopics.length, error: 'Kafka connection failed' };
    } finally {
      await admin.disconnect().catch(() => {});
    }
  }

  async listMessages(limit) {
    if (!this.configured) return [];
    const messages = [];
    for (const topic of this.config.dlqTopics) {
      const admin = this.kafka.admin();
      let offsets;
      try {
        await admin.connect();
        offsets = await admin.fetchTopicOffsets(topic);
      } finally {
        await admin.disconnect().catch(() => {});
      }
      if (!offsets?.length) continue;
      const perPartition = Math.max(1, Math.ceil(limit / offsets.length));
      const starts = new Map();
      const ends = new Map();
      for (const p of offsets) {
        const low = BigInt(p.low || '0');
        const high = BigInt(p.high || p.offset || '0');
        const start = high > BigInt(perPartition) ? high - BigInt(perPartition) : 0n;
        starts.set(Number(p.partition), start > low ? start : low);
        ends.set(Number(p.partition), high);
      }
      const consumer = this.kafka.consumer({
        groupId: `qds-inspect-${randomUUID()}`,
        allowAutoTopicCreation: false,
        sessionTimeout: 10000,
        heartbeatInterval: 3000,
        maxWaitTimeInMs: 350,
        retry: { retries: 1, initialRetryTime: 150 }
      });
      let stopped = false;
      let runPromise;
      const finished = new Set([...ends].filter(([, high]) => high === 0n).map(([partition]) => partition));
      try {
        await consumer.connect();
        await consumer.subscribe({ topics: [topic], fromBeginning: true });
        const assigned = new Promise((resolve) => consumer.on(consumer.events.GROUP_JOIN, resolve));
        runPromise = consumer.run({
          autoCommit: false,
          eachMessage: async ({ topic: messageTopic, partition, message }) => {
            const part = Number(partition);
            const offset = BigInt(message.offset);
            if (offset < (starts.get(part) || 0n)) return;
            const rawHeaders = message.headers || {};
            const headers = Object.fromEntries(Object.entries(rawHeaders).map(([k, v]) => [k, Buffer.isBuffer(v) ? v.toString('utf8') : v]));
            const payload = parsePayload(message.value);
            const id = `kafka:${messageTopic}:${part}:${message.offset}`;
            const target = this.config.replayTopicMap[messageTopic] || '';
            const timestamp = message.timestamp && message.timestamp !== '0' ? Number(message.timestamp) : Date.now();
            const normalized = normalizeMessage({
              id, broker: this.name, topic: messageTopic, partition: part, offset: message.offset,
              key: message.key, trace: headers.trace_id || headers.traceId || headers['x-trace-id'],
              timestamp, payload, headers, attempts: payload.attempts || headers['x-attempts'] || 1,
              replayTarget: target
            });
            this.refs.remember(id, {
              broker: this.name, topic: messageTopic, partition: part,
              key: message.key, value: message.value, headers: rawHeaders,
              replayTarget: target
            });
            messages.push(normalized);
            const high = ends.get(part);
            if (high != null && offset >= high - 1n) finished.add(part);
            if (finished.size >= ends.size || messages.length >= limit * 2) {
              if (!stopped) { stopped = true; consumer.stop().catch(() => {}); }
            }
          }
        }).catch((error) => { if (!stopped) throw error; });
        await Promise.race([assigned, new Promise((_, reject) => setTimeout(() => reject(new Error('Kafka consumer assignment timed out')), 7000))]);
        for (const [partition, offset] of starts) {
          if ((ends.get(partition) || 0n) > 0n) consumer.seek({ topic, partition, offset: String(offset) });
        }
        const deadline = Date.now() + 4500;
        while (!stopped && Date.now() < deadline) await new Promise((resolve) => setTimeout(resolve, 100));
        if (!stopped) { stopped = true; await consumer.stop(); }
        await Promise.race([runPromise, new Promise((resolve) => setTimeout(resolve, 1000))]).catch(() => {});
      } finally {
        await consumer.disconnect().catch(() => {});
      }
    }
    return messages.sort((a, b) => b.firstSeen.localeCompare(a.firstSeen)).slice(0, limit);
  }

  async replay(entries, requestId) {
    if (!this.configured) throw new Error('Kafka adapter is not configured');
    const producer = this.kafka.producer({ allowAutoTopicCreation: false, idempotent: true, maxInFlightRequests: 1 });
    const results = [];
    try {
      await producer.connect();
      for (const entry of entries) {
        const ref = entry.ref;
        const target = ref.replayTarget || this.config.replayTopicMap[ref.topic];
        if (!target) { results.push({ id: entry.id, ok: false, error: `No replay topic mapping configured for ${ref.topic}` }); continue; }
        try {
          const headers = { ...(ref.headers || {}), 'x-queue-doctor-replay-id': requestId };
          await producer.send({
            topic: target,
            acks: -1,
            messages: [{ key: ref.key, value: ref.value, headers, ...(ref.partition != null ? { partition: ref.partition } : {}) }]
          });
          results.push({ id: entry.id, ok: true, target });
        } catch {
          results.push({ id: entry.id, ok: false, error: `Kafka publish failed for ${target}` });
        }
      }
    } finally {
      await producer.disconnect().catch(() => {});
    }
    return results;
  }
}

module.exports = { KafkaAdapter };
