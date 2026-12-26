-- Add owned_jetpacks and default_jetpack_id columns for purchasable jetpacks with dash skills.
ALTER TABLE users ADD COLUMN owned_jetpacks TEXT NOT NULL DEFAULT '["starter"]';
ALTER TABLE users ADD COLUMN default_jetpack_id TEXT NOT NULL DEFAULT 'starter';
