class MessageRefStore {
  constructor({ ttlMs = 10 * 60 * 1000, maxEntries = 5000, now = Date.now } = {}) {
    this.ttlMs = ttlMs;
    this.maxEntries = maxEntries;
    this.now = now;
    this.items = new Map();
  }
  remember(id, ref) {
    this.prune();
    this.items.delete(id);
    this.items.set(id, { ref, expiresAt: this.now() + this.ttlMs });
    while (this.items.size > this.maxEntries) this.items.delete(this.items.keys().next().value);
  }
  get(id) {
    const item = this.items.get(id);
    if (!item) return null;
    if (item.expiresAt <= this.now()) { this.items.delete(id); return null; }
    return item.ref;
  }
  prune() {
    const now = this.now();
    for (const [id, item] of this.items) if (item.expiresAt <= now) this.items.delete(id);
  }
}

class ReplayRequestStore {
  constructor({ ttlMs = 10 * 60 * 1000, maxEntries = 1000, now = Date.now } = {}) {
    this.ttlMs = ttlMs;
    this.maxEntries = maxEntries;
    this.now = now;
    this.items = new Map();
  }
  get(key) {
    const item = this.items.get(key);
    if (!item) return null;
    if (item.expiresAt <= this.now()) { this.items.delete(key); return null; }
    return item.value;
  }
  set(key, value) {
    this.prune();
    this.items.set(key, { value, expiresAt: this.now() + this.ttlMs });
    while (this.items.size > this.maxEntries) this.items.delete(this.items.keys().next().value);
  }
  prune() {
    const now = this.now();
    for (const [key, item] of this.items) if (item.expiresAt <= now) this.items.delete(key);
  }
}

module.exports = { MessageRefStore, ReplayRequestStore };
