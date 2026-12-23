const path = require('node:path');
const dotenv = require('dotenv');
dotenv.config({ path: path.resolve(__dirname, '..', '.env') });

function list(value) {
  return String(value || '').split(',').map((item) => item.trim()).filter(Boolean);
}

function mapping(value, label) {
  if (!value) return {};
  try {
    const parsed = JSON.parse(value);
    if (!parsed || Array.isArray(parsed) || typeof parsed !== 'object') throw new Error('must be a JSON object');
    return parsed;
  } catch (error) {
    throw new Error(`${label} must be valid JSON: ${error.message}`);
  }
}

const config = {
  host: process.env.HOST || '127.0.0.1',
  port: Number(process.env.PORT || 8000),
  maxMessages: Math.min(1000, Math.max(1, Number(process.env.MAX_MESSAGES || 250))),
  kafka: {
    brokers: list(process.env.KAFKA_BROKERS),
    dlqTopics: list(process.env.KAFKA_DLQ_TOPICS),
    replayTopicMap: mapping(process.env.KAFKA_REPLAY_TOPIC_MAP, 'KAFKA_REPLAY_TOPIC_MAP'),
    clientId: process.env.KAFKA_CLIENT_ID || 'queue-deadletter-studio',
    ssl: process.env.KAFKA_SSL === 'true',
    saslMechanism: process.env.KAFKA_SASL_MECHANISM || '',
    saslUsername: process.env.KAFKA_SASL_USERNAME || '',
    saslPassword: process.env.KAFKA_SASL_PASSWORD || ''
  },
  rabbit: {
    url: process.env.RABBITMQ_URL || '',
    managementUrl: process.env.RABBITMQ_MANAGEMENT_URL || '',
    username: process.env.RABBITMQ_MANAGEMENT_USER || '',
    password: process.env.RABBITMQ_MANAGEMENT_PASSWORD || '',
    vhost: process.env.RABBITMQ_VHOST || '/',
    dlqQueues: list(process.env.RABBITMQ_DLQ_QUEUES),
    replayQueueMap: mapping(process.env.RABBITMQ_REPLAY_QUEUE_MAP, 'RABBITMQ_REPLAY_QUEUE_MAP')
  },
  redis: {
    url: process.env.REDIS_URL || '',
    dlqStreams: list(process.env.REDIS_DLQ_STREAMS),
    replayStreamMap: mapping(process.env.REDIS_REPLAY_STREAM_MAP, 'REDIS_REPLAY_STREAM_MAP')
  }
};

module.exports = { config, list, mapping };
