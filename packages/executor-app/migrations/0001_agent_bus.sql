-- Agent Bus Executor App SQLite schema (non-secret operational metadata only; never stores bearer tokens or whsec_ secrets)

CREATE TABLE IF NOT EXISTS bus_config (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  olympus_url TEXT NOT NULL,
  executor_mcp_url TEXT NOT NULL,
  webhook_url TEXT,
  allow_insecure_http INTEGER NOT NULL DEFAULT 0,
  updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS event_routes (
  route_key TEXT PRIMARY KEY,
  event_name TEXT NOT NULL,
  subscription_id TEXT NOT NULL,
  webhook_url TEXT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('active', 'unsubscribed')),
  expires_at TEXT NOT NULL,
  refresh_before TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_event_routes_status_refresh ON event_routes(status, refresh_before);

CREATE TABLE IF NOT EXISTS deliveries (
  id TEXT PRIMARY KEY,
  kind TEXT NOT NULL,
  target TEXT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('delivered', 'queued', 'failed', 'renewed')),
  detail TEXT NOT NULL,
  created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_deliveries_created_at ON deliveries(created_at DESC);
