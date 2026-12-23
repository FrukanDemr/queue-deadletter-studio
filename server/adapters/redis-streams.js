const { createClient } = require('redis');
const { normalizeMessage, parsePayload } = require('./common');

function timestampFromStreamId(id) {
  const millis = Number(String(id).split('-')[0]);
  return Number.isFinite(millis) && millis > 0 ? millis : Date.now();
}
function parseMaybeJson(value) {
  if (typeof value !== 'string') return value;
  try { return JSON.parse(value); } catch { return value; }
}

class RedisStreamsAdapter {
  constructor(config, refs, { clientFactory = createClient } = {}) {
    this.config = config;
    this.refs = refs;
    this.clientFactory = clientFactory;
    this.name = 'Redis Streams';
    this.configured = Boolean(config.url && config.dlqStreams.length);
  }

  async withClient(fn) {
    const client = this.clientFactory({ url: this.config.url, socket: { connectTimeout: 5000, reconnectStrategy: false } });
    client.on('error', () => {});
    try {
      await client.connect();
      return await fn(client);
    } finally {
      if (client.isOpen) await client.quit().catch(() => {});
    }
  }

  async health() {
    if (!this.configured) return { broker: this.name, configured: false, connected: false, targets: this.config.dlqStreams.length };
    try {
      await this.withClient((client) => client.ping());
      return { broker: this.name, configured: true, connected: true, targets: this.config.dlqStreams.length };
    } catch {
      return { broker: this.name, configured: true, connected: false, targets: this.config.dlqStreams.length, error: 'Redis connection failed' };
    }
  }

  async listMessages(limit) {
    if (!this.configured) return [];
    return this.withClient(async (client) => {
      const all = [];
      for (const stream of this.config.dlqStreams) {
        const rows = await client.xRevRange(stream, '+', '-', { COUNT: Math.min(limit, 1000) });
        for (const row of rows) {
          const fields = row.message || {};
          const payloadField = fields.payload ?? fields.message ?? fields.data;
          let payload = payloadField !== undefined ? parseMaybeJson(payloadField) : fields;
          if (typeof payload !== 'object' || payload === null || Array.isArray(payload)) payload = { value: payload };
          const headers = parseMaybeJson(fields.headers || {});
          const target = this.config.replayStreamMap[stream] || '';
          const id = `redis:${stream}:${row.id}`;
          const normalized = normalizeMessage({
            id, broker: this.name, topic: stream, partition: row.id,
            key: fields.key || fields.messageId || row.id,
            trace: fields.traceId || fields.trace_id,
            timestamp: Number(fields.timestamp) || Number(fields.createdAt) || timestampFromStreamId(row.id),
            payload, headers: typeof headers === 'object' ? headers : {},
            attempts: fields.attempts || fields.retryCount || 1,
            replayTarget: target
          });
          this.refs.remember(id, { broker: this.name, stream, entryId: row.id, fields: { ...fields }, replayTarget: target });
          all.push(normalized);
        }
      }
      return all.slice(0, limit);
    });
  }

  async replay(entries, requestId) {
    if (!this.configured) throw new Error('Redis Streams adapter is not configured');
    return this.withClient(async (client) => {
      const results = [];
      for (const entry of entries) {
        const ref = entry.ref;
        const target = this.config.replayStreamMap[ref.stream] || '';
        if (!target) { results.push({ id: entry.id, ok: false, error: `No replay stream mapping configured for ${ref.stream}` }); continue; }
        try {
          const fields = {
            ...ref.fields,
            _replayedFrom: ref.stream,
            _replayedFromId: ref.entryId,
            _queueDoctorReplayId: requestId,
            _queueDoctorReplayedAt: new Date().toISOString()
          };
          const targetId = await client.xAdd(target, '*', fields);
          results.push({ id: entry.id, ok: true, target, targetId });
        } catch {
          results.push({ id: entry.id, ok: false, error: `Redis XADD failed for ${target}` });
        }
      }
      return results;
    });
  }
}

module.exports = { RedisStreamsAdapter, timestampFromStreamId, parseMaybeJson };
