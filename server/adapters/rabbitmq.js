const amqp = require('amqplib');
const { normalizeMessage, parsePayload, stableId } = require('./common');

const RABBIT_COPY_FIELDS = ['contentType','contentEncoding','headers','deliveryMode','priority','correlationId','replyTo','expiration','messageId','timestamp','type','userId','appId','clusterId'];

function managementBase(value) { return String(value || '').replace(/\/+$/, ''); }
function rabbitProps(properties = {}) {
  const out = {};
  for (const field of RABBIT_COPY_FIELDS) if (properties[field] !== undefined && properties[field] !== null) out[field] = properties[field];
  return out;
}

class RabbitAdapter {
  constructor(config, refs, { fetchImpl = fetch } = {}) {
    this.config = config;
    this.refs = refs;
    this.fetch = fetchImpl;
    this.name = 'RabbitMQ';
    this.configured = Boolean(config.managementUrl && config.username && config.dlqQueues.length);
  }

  authHeaders() {
    const token = Buffer.from(`${this.config.username}:${this.config.password}`).toString('base64');
    return { authorization: `Basic ${token}`, 'content-type': 'application/json' };
  }

  async request(path, options = {}) {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 8000);
    try {
      const response = await this.fetch(`${managementBase(this.config.managementUrl)}/api/${path}`, {
        ...options, headers: { ...this.authHeaders(), ...(options.headers || {}) }, signal: controller.signal
      });
      if (!response.ok) throw new Error(`RabbitMQ Management API returned HTTP ${response.status}`);
      return response.status === 204 ? null : response.json();
    } finally { clearTimeout(timer); }
  }

  async health() {
    if (!this.configured) return { broker: this.name, configured: false, connected: false, targets: this.config.dlqQueues.length };
    try {
      await this.request('overview');
      return { broker: this.name, configured: true, connected: true, targets: this.config.dlqQueues.length };
    } catch {
      return { broker: this.name, configured: true, connected: false, targets: this.config.dlqQueues.length, error: 'RabbitMQ Management API connection failed' };
    }
  }

  async listMessages(limit) {
    if (!this.configured) return [];
    const messages = [];
    const vhost = encodeURIComponent(this.config.vhost);
    for (const queue of this.config.dlqQueues) {
      const queuePath = `queues/${vhost}/${encodeURIComponent(queue)}/get`;
      const result = await this.request(queuePath, {
        method: 'POST',
        body: JSON.stringify({ count: Math.min(limit, 250), ackmode: 'ack_requeue_true', encoding: 'auto' })
      });
      for (const [index, row] of (Array.isArray(result) ? result : []).entries()) {
        const properties = row.properties || {};
        const body = row.payload_encoding === 'base64' ? Buffer.from(row.payload || '', 'base64') : Buffer.from(row.payload || '', 'utf8');
        const payload = parsePayload(body);
        const headers = properties.headers || {};
        const rawId = properties.messageId || properties.correlationId || stableId([queue, body.toString('base64'), index, row.routing_key]);
        const id = `rabbit:${queue}:${rawId}`;
        const attempts = headers['x-attempts'] || headers['x-retry-count'] || headers['x-death']?.[0]?.count || payload.attempts || 1;
        const target = this.config.replayQueueMap[queue] || '';
        const normalized = normalizeMessage({
          id, broker: this.name, topic: queue, partition: row.routing_key || '',
          key: properties.messageId || properties.correlationId || row.routing_key,
          trace: headers.trace_id || headers.traceId || headers['x-trace-id'] || properties.correlationId,
          timestamp: properties.timestamp ? Number(properties.timestamp) * 1000 : Date.now(),
          payload, headers, attempts, replayTarget: target
        });
        this.refs.remember(id, {
          broker: this.name, queue, body, properties: rabbitProps(properties),
          replayTarget: target
        });
        messages.push(normalized);
      }
    }
    return messages.slice(0, limit);
  }

  async replay(entries, requestId) {
    if (!this.configured) throw new Error('RabbitMQ adapter is not configured');
    if (!this.config.url) throw new Error('RABBITMQ_URL is required for publishing replay copies');
    const connection = await amqp.connect(this.config.url, { timeout: 8000 });
    const channel = await connection.createConfirmChannel();
    const results = [];
    try {
      for (const entry of entries) {
        const ref = entry.ref;
        const target = ref.replayTarget || this.config.replayQueueMap[ref.queue];
        if (!target) { results.push({ id: entry.id, ok: false, error: `No replay queue mapping configured for ${ref.queue}` }); continue; }
        try {
          await channel.checkQueue(target);
          const headers = { ...(ref.properties?.headers || {}), 'x-queue-doctor-replay-id': requestId, 'x-queue-doctor-replayed-at': new Date().toISOString() };
          channel.sendToQueue(target, ref.body, { ...rabbitProps(ref.properties), headers });
          await channel.waitForConfirms();
          results.push({ id: entry.id, ok: true, target });
        } catch {
          results.push({ id: entry.id, ok: false, error: `RabbitMQ publish failed for ${target}` });
        }
      }
    } finally {
      await channel.close().catch(() => {});
      await connection.close().catch(() => {});
    }
    return results;
  }
}

module.exports = { RabbitAdapter, rabbitProps };
