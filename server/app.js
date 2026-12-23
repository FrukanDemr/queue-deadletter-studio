const path = require('node:path');
const express = require('express');
const helmet = require('helmet');
const { MessageRefStore, ReplayRequestStore } = require('./store');
const { createAdapters } = require('./adapters');

const PUBLIC_DIR = path.resolve(__dirname, '..');
const SAFE_ADAPTER_ERROR = {
  Kafka: 'Kafka read failed',
  RabbitMQ: 'RabbitMQ Management API read failed',
  'Redis Streams': 'Redis Streams read failed'
};

function createApp({ config, adapters, refs = new MessageRefStore(), replayRequests = new ReplayRequestStore(), jobs = [] } = {}) {
  const brokerAdapters = adapters || createAdapters(config, refs);
  const adapterByName = new Map(brokerAdapters.map((adapter) => [adapter.name, adapter]));
  const replayJobLog = jobs;
  const app = express();
  app.disable('x-powered-by');
  app.use(helmet({
    contentSecurityPolicy: { directives: {
      defaultSrc: ["'self'"], scriptSrc: ["'self'"], styleSrc: ["'self'", "'unsafe-inline'", 'https://fonts.googleapis.com'],
      fontSrc: ["'self'", 'https://fonts.gstatic.com', 'data:'], imgSrc: ["'self'", 'data:'], connectSrc: ["'self'"]
    } }
  }));
  app.use(express.json({ limit: '1mb' }));

  app.get('/api/health', async (_req, res) => {
    const checks = await Promise.all(brokerAdapters.map((adapter) => adapter.health()));
    const configured = checks.some((check) => check.configured);
    const connected = checks.some((check) => check.connected);
    res.json({ mode: connected ? 'live' : configured ? 'configured-unavailable' : 'demo', brokers: checks });
  });

  app.get('/api/messages', async (req, res) => {
    const limit = Math.min(config.maxMessages, Math.max(1, Number(req.query.limit) || config.maxMessages));
    const configured = brokerAdapters.filter((adapter) => adapter.configured);
    if (!configured.length) return res.json({ mode: 'demo', messages: [], brokers: [], warnings: [] });
    const settled = await Promise.all(configured.map(async (adapter) => {
      try { return { adapter, messages: await adapter.listMessages(limit), ok: true }; }
      catch { return { adapter, messages: [], ok: false, error: SAFE_ADAPTER_ERROR[adapter.name] || 'Broker read failed' }; }
    }));
    const messages = settled.flatMap((item) => item.messages).sort((a, b) => String(b.firstSeen).localeCompare(String(a.firstSeen))).slice(0, limit);
    const brokers = settled.map(({ adapter, ok, messages: rows }) => ({ broker: adapter.name, ok, count: rows.length }));
    const warnings = settled.filter((item) => !item.ok).map((item) => item.error);
    if (!settled.some((item) => item.ok)) return res.status(503).json({ mode: 'unavailable', messages: [], brokers, warnings });
    res.json({ mode: warnings.length ? 'partial' : 'live', messages, brokers, warnings });
  });

  app.get('/api/jobs', (_req, res) => res.json({ jobs: replayJobLog.slice(0, 100) }));

  app.post('/api/replay', async (req, res) => {
    const ids = Array.isArray(req.body?.ids) ? [...new Set(req.body.ids.filter((id) => typeof id === 'string' && id.length <= 512))] : [];
    const requestId = typeof req.body?.requestId === 'string' && /^[a-zA-Z0-9_-]{8,100}$/.test(req.body.requestId) ? req.body.requestId : '';
    if (!ids.length || ids.length > 500) return res.status(400).json({ error: 'Provide between 1 and 500 message IDs.' });
    if (!requestId) return res.status(400).json({ error: 'A requestId between 8 and 100 safe characters is required.' });
    const previous = replayRequests.get(requestId);
    if (previous) {
      if (previous.pending) return res.status(409).json({ error: 'This replay request is already being processed.' });
      return res.status(previous.status).json(previous.body);
    }
    const entries = ids.map((id) => ({ id, ref: refs.get(id) }));
    const missing = entries.filter((item) => !item.ref).map((item) => item.id);
    if (missing.length) return res.status(409).json({ error: 'Some messages are no longer in the short-lived replay cache. Refresh the DLQ list before retrying.', missing });
    replayRequests.set(requestId, { pending: true });
    const grouped = new Map();
    for (const entry of entries) {
      const name = entry.ref.broker;
      if (!grouped.has(name)) grouped.set(name, []);
      grouped.get(name).push(entry);
    }
    const results = [];
    for (const [name, group] of grouped) {
      const adapter = adapterByName.get(name);
      if (!adapter || !adapter.configured) {
        results.push(...group.map((entry) => ({ id: entry.id, ok: false, error: `${name} adapter is not configured` })));
        continue;
      }
      try { results.push(...await adapter.replay(group, requestId)); }
      catch { results.push(...group.map((entry) => ({ id: entry.id, ok: false, error: `${name} replay failed; inspect the destination before retrying` }))); }
    }
    const succeeded = results.filter((result) => result.ok).length;
    const failed = results.length - succeeded;
    const job = {
      id: `rpl_${requestId.slice(0, 12)}`,
      name: `Manual replay · ${[...grouped.keys()].join(', ')}`,
      started: new Date().toISOString(),
      messages: results.length,
      succeeded,
      failed,
      status: failed ? (succeeded ? 'partial' : 'failed') : 'completed',
      results
    };
    replayJobLog.unshift(job);
    replayJobLog.splice(100);
    const body = { requestId, job, results, copySemantics: 'published copies to mapped destinations; originals remain in the DLQ' };
    const status = failed ? 207 : 200;
    replayRequests.set(requestId, { pending: false, status, body });
    res.status(status).json(body);
  });

  const publicFiles = new Set(['/','/index.html','/app.js','/styles.css']);
  app.get([...publicFiles], (_req, res) => {
    const requested = _req.path === '/' ? '/index.html' : _req.path;
    res.sendFile(path.join(PUBLIC_DIR, requested.slice(1)));
  });
  app.use((error, _req, res, _next) => {
    const status = error.status || 500;
    res.status(status).json({ error: status === 413 ? 'Request body is too large.' : 'The local API could not complete the request.' });
  });
  return app;
}

module.exports = { createApp };
