-- Store canonical `2026-07-28` MCP Events subscription `arguments` JSON per route for clean `events/unsubscribe` and renewal.
ALTER TABLE event_routes ADD COLUMN arguments_json TEXT NOT NULL DEFAULT '{}';
