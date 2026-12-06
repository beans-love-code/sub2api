-- NULL inherits the current agent rebate rate. Overrides belong to the current invitation relation.
ALTER TABLE user_affiliates
    ADD COLUMN IF NOT EXISTS customer_rebate_rate_percent NUMERIC(6,3)
    CHECK (customer_rebate_rate_percent BETWEEN 0 AND 100);
