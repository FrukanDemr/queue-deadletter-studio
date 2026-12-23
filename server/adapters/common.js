const crypto = require('node:crypto');

function asText(value) {
  if (value == null) return '';
  if (Buffer.isBuffer(value)) return value.toString('utf8');
  if (typeof value === 'string') return value;
  return String(value);
}

function parsePayload(value) {
  const raw = asText(value);
  if (!raw) return {};
  try { return JSON.parse(raw); }
  catch { return { raw }; }
}

function safeJson(value) {
  if (Buffer.isBuffer(value)) return value.toString('utf8');
  if (value instanceof Date) return value.toISOString();
  if (Array.isArray(value)) return value.map(safeJson);
  if (value && typeof value === 'object') {
    return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, safeJson(item)]));
  }
  return value;
}

function classifyCause(payload = {}, headers = {}) {
  const hint = [
    payload.error, payload.errorMessage, payload.failureReason, payload.deadLetterReason,
    payload.reason, payload.exception, payload.message, headers['x-dead-letter-reason'],
    headers['error'], headers['x-error-message'], headers['x-death']?.[0]?.reason
  ].map(asText).filter(Boolean).join(' ').toLowerCase();
  if (/unauthori[sz]ed|authorization|forbidden|auth(?:entication)? failure/.test(hint)) return 'Authorization failure';
  if (/schema|validation|invalid field|type mismatch/.test(hint)) return 'Schema validation failure';
  if (/timeout|timed out|acknowledg(?:e)?ment/.test(hint)) return 'Timeout / acknowledgement';
  if (/\b429\b|rate.?limit|too many requests/.test(hint)) return 'Upstream rate limit';
  if (/\b503\b|\b502\b|\b504\b|service unavailable|upstream.*5\d\d/.test(hint)) return 'Upstream 5xx response';
  if (/payload.*too large|message.*too large|size limit|oversiz/.test(hint)) return 'Payload too large';
  if (/malformed|parse error|unexpected token|invalid json/.test(hint)) return 'Malformed payload';
  if (/missing|required field/.test(hint)) return 'Missing required field';
  return hint ? 'Delivery error' : 'Unclassified failure';
}

function retryStatus(cause, attempts = 1) {
  if (/authorization|schema|payload too large|malformed|missing required/i.test(cause)) return 'blocked';
  if (Number(attempts) >= 12) return 'blocked';
  return 'retryable';
}

function stableId(parts) {
  return crypto.createHash('sha256').update(parts.map(asText).join('\u001f')).digest('hex').slice(0, 20);
}

function normalizeMessage({ id, broker, topic, partition = '', offset = '', key = '', trace = '', timestamp = Date.now(), payload = {}, headers = {}, attempts = 1, replayTarget = '' }) {
  const cleanPayload = safeJson(payload);
  const cleanHeaders = safeJson(headers);
  const cause = classifyCause(cleanPayload, cleanHeaders);
  return {
    id: String(id), broker, topic, cause,
    attempts: Math.max(1, Number(attempts) || 1),
    firstSeen: Number.isFinite(Number(timestamp)) ? new Date(Number(timestamp)).toISOString() : String(timestamp),
    status: retryStatus(cause, attempts),
    partition: String(partition), key: asText(key), trace: asText(trace),
    payload: cleanPayload, headers: cleanHeaders, offset: String(offset), replayTarget
  };
}

module.exports = { asText, parsePayload, safeJson, classifyCause, retryStatus, stableId, normalizeMessage };
