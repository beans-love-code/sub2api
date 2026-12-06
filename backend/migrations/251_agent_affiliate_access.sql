-- Agent access is explicitly granted by administrators; never auto-enable users.
ALTER TABLE user_affiliates ADD COLUMN IF NOT EXISTS agent_enabled boolean NOT NULL DEFAULT false;
ALTER TABLE user_affiliates ADD COLUMN IF NOT EXISTS agent_rebate_rate_percent numeric(6,3) NOT NULL DEFAULT 5 CHECK (agent_rebate_rate_percent >= 0 AND agent_rebate_rate_percent <= 100);
