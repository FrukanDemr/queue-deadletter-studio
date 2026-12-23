# Backend notes

The API listens on `127.0.0.1` by default and serves the existing UI from the same origin. Broker addresses and mapping rules are read from environment variables (`.env` for direct local runs; Compose injects its own values).

- `GET /api/health` checks only configured connectors and reports names/counts, never credentials.
- `GET /api/messages?limit=250` performs bounded reads and caches opaque broker references for 10 minutes in process memory.
- `POST /api/replay` accepts `{ "requestId": "...", "ids": ["..."] }`; repeat submissions with the same request ID return the cached result while this process remains running.
- `GET /api/jobs` returns the current process's last 100 replay job records.

Reads do not acknowledge/remove DLQ messages. Replay publishes a copy to the configured target and preserves the original DLQ entry. This is intentionally at-least-once copy behavior, not cross-broker exactly-once delivery or a destructive move. Review destination mappings before use.
