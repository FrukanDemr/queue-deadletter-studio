const { config } = require('./config');
const { createApp } = require('./app');
const { MessageRefStore, ReplayRequestStore } = require('./store');
const { createAdapters } = require('./adapters');

const refs = new MessageRefStore();
const adapters = createAdapters(config, refs);
const app = createApp({ config, adapters, refs, replayRequests: new ReplayRequestStore() });
const server = app.listen(config.port, config.host, () => {
  console.log(`Queue & DLQ Doctor listening at http://${config.host}:${config.port}`);
  console.log(`Configured adapters: ${adapters.filter((adapter) => adapter.configured).map((adapter) => adapter.name).join(', ') || 'none (demo sample mode)'}`);
});

let closing = false;
async function shutdown(signal) {
  if (closing) return;
  closing = true;
  console.log(`Received ${signal}; stopping local server.`);
  server.close(async () => process.exit(0));
  setTimeout(() => process.exit(1), 5000).unref();
}
process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));
