-- Lagos Skies Match Replays & Voice Clips — Cloudflare D1 Schema
-- Apply with:
--   npx wrangler d1 execute lagos-skies-db --remote --file=migrations/0003_replays.sql

ALTER TABLE match_history ADD COLUMN room_name TEXT NOT NULL DEFAULT '';
ALTER TABLE match_history ADD COLUMN started_at TEXT NOT NULL DEFAULT '';
ALTER TABLE match_history ADD COLUMN replay_key TEXT NOT NULL DEFAULT '';
ALTER TABLE match_history ADD COLUMN replay_bytes INTEGER NOT NULL DEFAULT 0;
ALTER TABLE match_history ADD COLUMN players_json TEXT NOT NULL DEFAULT '[]';
ALTER TABLE match_history ADD COLUMN highlights_json TEXT NOT NULL DEFAULT '[]';
ALTER TABLE match_history ADD COLUMN voice_clip_count INTEGER NOT NULL DEFAULT 0;

CREATE TABLE IF NOT EXISTS match_voice_clips (
  id TEXT PRIMARY KEY,
  match_id TEXT NOT NULL,
  user_id TEXT NOT NULL,
  username TEXT NOT NULL,
  slot INTEGER NOT NULL,
  team INTEGER NOT NULL DEFAULT 0,
  channel TEXT NOT NULL DEFAULT 'all',
  start_ms INTEGER NOT NULL,
  duration_ms INTEGER NOT NULL,
  mime_type TEXT NOT NULL,
  storage_key TEXT NOT NULL,
  size_bytes INTEGER NOT NULL,
  created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_match_voice_clips_match ON match_voice_clips(match_id, start_ms);
CREATE INDEX IF NOT EXISTS idx_match_history_ended ON match_history(ended_at DESC);
