const { KafkaAdapter } = require('./kafka');
const { RabbitAdapter } = require('./rabbitmq');
const { RedisStreamsAdapter } = require('./redis-streams');

function createAdapters(config, refs, overrides = {}) {
  return [
    new KafkaAdapter(config.kafka, refs, overrides.kafka),
    new RabbitAdapter(config.rabbit, refs, overrides.rabbit),
    new RedisStreamsAdapter(config.redis, refs, overrides.redis)
  ];
}

module.exports = { createAdapters };
